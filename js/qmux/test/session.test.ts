import { expect, test } from "bun:test";
import * as Frame from "../src/frame.ts";
import Session from "../src/session.ts";
import * as Stream from "../src/stream.ts";
import { VarInt } from "../src/varint.ts";

class FakeSocket {
	static last: FakeSocket;
	protocol = "qmux-00";
	bufferedAmount = 0;
	sent: Frame.Any[] = [];
	onsent?: (frame: Frame.Any) => void;
	onopen?: () => void;
	onmessage?: (event: { data: ArrayBuffer }) => void;

	constructor() {
		FakeSocket.last = this;
	}

	send(data: Uint8Array) {
		const frame = Frame.decode(data, "qmux-00");
		if (!frame) return;
		this.sent.push(frame);
		this.onsent?.(frame);
	}

	close() {}

	deliver(frame: Frame.Any) {
		this.onmessage?.({ data: new Uint8Array(Frame.encode(frame, "qmux-00")).buffer });
	}

	receive(index: bigint, data: string, fin: boolean, dir: Stream.DirType = Stream.Dir.Uni, server = true) {
		const id = Stream.Id.create(index, dir, server);
		this.deliver({ type: "stream", id, data: new TextEncoder().encode(data), fin });
	}

	/** Let the peer allow us streams. */
	open(initialMaxData = 1_000_000n) {
		this.onopen?.();
		this.deliver({
			type: "transport_parameters",
			params: {
				initialMaxData,
				initialMaxStreamDataBidiLocal: 1_000_000n,
				initialMaxStreamDataBidiRemote: 1_000_000n,
				initialMaxStreamDataUni: 1_000_000n,
				initialMaxStreamsBidi: 1n,
				initialMaxStreamsUni: 2n,
			},
		});
	}
}

globalThis.WebSocket = FakeSocket as unknown as typeof WebSocket;

test("data in flight after cancel() does not open a new stream", async () => {
	const session = new Session("https://example.test", { config: { maxData: 8n } });
	const ws = FakeSocket.last;
	ws.onopen?.();

	const incoming = session.incomingUnidirectionalStreams.getReader();
	ws.receive(0n, "a", false);
	const { value: stopped } = await incoming.read();
	await stopped?.cancel();

	ws.receive(0n, "123456", false);
	ws.receive(0n, "", true);
	ws.receive(1n, "next", true);

	const { value: next } = await incoming.read();
	const { value: chunk } = await (next as ReadableStream<Uint8Array>).getReader().read();
	expect(new TextDecoder().decode(chunk)).toBe("next");

	// The discarded bytes went back to the connection window.
	expect(ws.sent).toContainEqual({ type: "max_data", max: 15n });
});

test("a cancelled peer stream holds its slot until FIN or RESET_STREAM", async () => {
	const session = new Session("https://example.test", { config: { maxStreamsUni: 2n } });
	const ws = FakeSocket.last;
	ws.open();

	const incoming = session.incomingUnidirectionalStreams.getReader();
	const granted = () => ws.sent.filter((frame) => frame.type === "max_streams_uni");
	for (const index of [0n, 1n]) {
		ws.receive(index, "a", false);
		const { value } = await incoming.read();
		await value?.cancel();
	}
	expect(granted()).toEqual([]);

	ws.receive(0n, "", true);
	ws.deliver({
		type: "reset_stream",
		id: Stream.Id.create(1n, Stream.Dir.Uni, true),
		code: VarInt.from(0),
	});
	expect(granted().at(-1)).toEqual({ type: "max_streams_uni", max: 4n });
});

test("late data for our own cancelled stream returns the connection window", async () => {
	const session = new Session("https://example.test", { config: { maxData: 8n, maxStreamsBidi: 1n } });
	const ws = FakeSocket.last;
	ws.open();

	const { readable } = await session.createBidirectionalStream();
	await readable.cancel();
	ws.receive(0n, "123456", false, Stream.Dir.Bi, false);

	expect(ws.sent).toContainEqual({ type: "max_data", max: 14n });
	// Our own stream is not one of the peer's slots.
	ws.receive(0n, "", true, Stream.Dir.Bi, false);
	expect(ws.sent.map((frame) => frame.type)).not.toContain("max_streams_bidi");
});

test("no data follows the RESET_STREAM that answers STOP_SENDING", async () => {
	const session = new Session("https://example.test");
	const ws = FakeSocket.last;
	ws.open();

	const writer = (await session.createUnidirectionalStream()).getWriter();
	ws.bufferedAmount = 1 << 20; // the write waits for the socket to drain
	const write = writer.write(new Uint8Array(1)).catch(() => {});
	await new Promise((resolve) => setTimeout(resolve, 20));
	ws.deliver({
		type: "stop_sending",
		id: Stream.Id.create(0n, Stream.Dir.Uni, false),
		code: VarInt.from(0),
	});
	ws.bufferedAmount = 0;
	await write;

	expect(ws.sent.map((frame) => frame.type)).toEqual(["transport_parameters", "reset_stream"]);
});

test("a write stopped between frames gives back only the credit it claimed", async () => {
	const session = new Session("https://example.test");
	const ws = FakeSocket.last;
	ws.open(20_000n);

	const first = (await session.createUnidirectionalStream()).getWriter();
	ws.onsent = (frame) => {
		if (frame.type !== "stream") return;
		ws.onsent = undefined;
		ws.deliver({ type: "stop_sending", id: frame.id, code: VarInt.from(0) });
	};
	await first.write(new Uint8Array(32_768)).catch(() => {});

	const second = (await session.createUnidirectionalStream()).getWriter();
	second.write(new Uint8Array(20_000)).catch(() => {});
	await new Promise((resolve) => setTimeout(resolve, 20));

	const bytes = ws.sent.reduce((total, frame) => total + (frame.type === "stream" ? frame.data.byteLength : 0), 0);
	expect(bytes).toBe(20_000);
	session.close();
});

test("a finished stream id is not reopened", async () => {
	const session = new Session("https://example.test");
	const ws = FakeSocket.last;
	ws.open();

	const incoming = session.incomingUnidirectionalStreams.getReader();
	const next = async () => {
		const { value } = await incoming.read();
		const { value: chunk } = await (value as ReadableStream<Uint8Array>).getReader().read();
		return new TextDecoder().decode(chunk);
	};

	// Lower ids may legitimately arrive after higher ones.
	for (const index of [4n, 1n, 0n, 3n, 2n]) ws.receive(index, `${index}`, true);
	for (let index = 0n; index <= 4n; index++) ws.receive(index, "again", true);
	ws.receive(5n, "5", true);

	for (const expected of ["4", "1", "0", "3", "2", "5"]) expect(await next()).toBe(expected);
});
