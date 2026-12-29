import { expect, spyOn, test } from "bun:test";
import { Credit } from "../src/credit.ts";
import * as Frame from "../src/frame.ts";
import Session from "../src/session.ts";
import * as Stream from "../src/stream.ts";
import { VarInt } from "../src/varint.ts";

class FakeSocket {
	static last: FakeSocket;
	static version: Frame.Version = "qmux-00";
	protocol = FakeSocket.version;
	bufferedAmount = 0;
	sent: Frame.Any[] = [];
	onsent?: (frame: Frame.Any) => void;
	onopen?: () => void;
	onmessage?: (event: { data: ArrayBuffer }) => void;

	constructor() {
		FakeSocket.last = this;
	}

	send(data: Uint8Array) {
		const frame = Frame.decode(data, this.protocol);
		if (!frame) return;
		this.sent.push(frame);
		this.onsent?.(frame);
	}

	close() {}

	deliver(frame: Frame.Any) {
		this.onmessage?.({ data: new Uint8Array(Frame.encode(frame, this.protocol)).buffer });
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

/** Open a session on the older `webtransport` wire. */
function legacySession(): Session {
	FakeSocket.version = "webtransport";
	const session = new Session("https://example.test");
	FakeSocket.version = "qmux-00";
	FakeSocket.last.onopen?.();
	return session;
}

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
	const write = writer.write(new Uint8Array(1)).catch((error) => error);
	await new Promise((resolve) => setTimeout(resolve, 20));
	ws.deliver({
		type: "stop_sending",
		id: Stream.Id.create(0n, Stream.Dir.Uni, false),
		code: VarInt.from(7),
	});
	ws.bufferedAmount = 0;
	expect(await write).toEqual(new Error("STOP_SENDING: 7"));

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
	await expect(first.write(new Uint8Array(32_768))).rejects.toThrow("STOP_SENDING: 0");

	const second = (await session.createUnidirectionalStream()).getWriter();
	second.write(new Uint8Array(20_000)).catch(() => {});
	await new Promise((resolve) => setTimeout(resolve, 20));

	const bytes = ws.sent.reduce((total, frame) => total + (frame.type === "stream" ? frame.data.byteLength : 0), 0);
	expect(bytes).toBe(20_000);
	session.close();
});

test("the older wire keeps stopped streams closed too", async () => {
	const session = legacySession();
	const ws = FakeSocket.last;

	const incoming = session.incomingUnidirectionalStreams.getReader();
	ws.receive(0n, "a", false);
	await (await incoming.read()).value?.cancel();
	ws.receive(0n, "late", true);
	ws.receive(1n, "next", true);
	const { value } = await (await incoming.read()).value.getReader().read();
	expect(new TextDecoder().decode(value)).toBe("next");

	ws.sent = [];
	ws.onsent = (frame) => {
		if (frame.type === "stream") ws.deliver({ type: "stop_sending", id: frame.id, code: VarInt.from(7) });
	};
	const writer = (await session.createUnidirectionalStream()).getWriter();
	await expect(writer.write(new Uint8Array(32_768))).rejects.toThrow("STOP_SENDING: 7");
	expect(ws.sent.map((frame) => frame.type)).toEqual(["stream", "reset_stream"]);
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

for (const [limit, maxData] of [
	["stream", 1_000_000n],
	["connection", 4n],
] as const) {
	test(`STOP_SENDING ends a write waiting for ${limit} credit`, async () => {
		const session = new Session("https://example.test");
		const ws = FakeSocket.last;
		ws.open(maxData);

		// The receive side stays open, so the stream's flow state survives.
		const { writable } = await session.createBidirectionalStream();
		const writer = writable.getWriter();
		const size = limit === "stream" ? 1_000_001 : 5;
		let error: unknown;
		writer.write(new Uint8Array(size)).catch((e) => {
			error = e;
		});
		await new Promise((resolve) => setTimeout(resolve, 20));
		expect(error).toBeUndefined();

		const id = Stream.Id.create(0n, Stream.Dir.Bi, false);
		ws.deliver({ type: "stop_sending", id, code: VarInt.from(7) });
		await new Promise((resolve) => setTimeout(resolve, 20));
		expect(error).toEqual(new Error("STOP_SENDING: 7"));

		const sent = ws.sent.reduce((n, frame) => n + (frame.type === "stream" ? frame.data.byteLength : 0), 0);
		const reset = ws.sent.find((frame) => frame.type === "reset_stream");
		expect(reset?.finalSize).toBe(BigInt(sent));
		expect(sent).toBeGreaterThan(0);
		session.close();
	});
}

test("a stopped stream does not wake the writers of other streams", async () => {
	const session = new Session("https://example.test");
	const ws = FakeSocket.last;
	ws.open(0n);

	// Both wait for connection credit.
	const first = (await session.createUnidirectionalStream()).getWriter().write(new Uint8Array(1));
	const second = (await session.createUnidirectionalStream()).getWriter().write(new Uint8Array(1));
	first.catch(() => {});
	await new Promise((resolve) => setTimeout(resolve, 20));

	const tryClaim = spyOn(Credit.prototype, "tryClaim");
	try {
		ws.deliver({ type: "stop_sending", id: Stream.Id.create(0n, Stream.Dir.Uni, false), code: VarInt.from(7) });
		await expect(first).rejects.toThrow("STOP_SENDING: 7");
		expect(tryClaim).not.toHaveBeenCalled();
	} finally {
		tryClaim.mockRestore();
	}

	ws.deliver({ type: "max_data", max: 1n });
	await second;
	session.close();
});

test("RESET_STREAM can be the only frame of a stream", async () => {
	const session = new Session("https://example.test", { config: { maxStreamsUni: 1n } });
	const ws = FakeSocket.last;
	ws.open();

	const reset: Frame.ResetStream = {
		type: "reset_stream",
		id: Stream.Id.create(0n, Stream.Dir.Uni, true),
		code: VarInt.from(7),
	};
	ws.deliver(reset);
	ws.deliver(reset); // a repeat gives nothing more back

	const { value } = await session.incomingUnidirectionalStreams.getReader().read();
	await expect((value as ReadableStream<Uint8Array>).getReader().read()).rejects.toThrow("RESET_STREAM: 7");
	expect(ws.sent.filter((frame) => frame.type === "max_streams_uni")).toEqual([{ type: "max_streams_uni", max: 2n }]);
});

test("STOP_SENDING can be the first frame of a bidi stream", async () => {
	const session = new Session("https://example.test");
	const ws = FakeSocket.last;
	ws.open();

	const id = Stream.Id.create(0n, Stream.Dir.Bi, true);
	ws.deliver({ type: "stop_sending", id, code: VarInt.from(7) });
	expect(ws.sent.at(-1)?.type).toBe("reset_stream");

	const { value } = await session.incomingBidirectionalStreams.getReader().read();
	const writer = (value as WebTransportBidirectionalStream).writable.getWriter();
	await expect(writer.write(new Uint8Array(1))).rejects.toThrow("STOP_SENDING: 7");

	// The data it overtook still arrives.
	ws.receive(0n, "late", true, Stream.Dir.Bi);
	const { value: chunk } = await (value as WebTransportBidirectionalStream).readable.getReader().read();
	expect(new TextDecoder().decode(chunk)).toBe("late");
});

// Bun has no abort signal before 1.4, and abort() then waits for the write.
const testAbort = test.if("signal" in WritableStreamDefaultController.prototype);

for (const [limit, maxData] of [
	["stream", 1_000_000n],
	["connection", 4n],
] as const) {
	testAbort(`abort() ends a write waiting for ${limit} credit`, async () => {
		const session = new Session("https://example.test");
		const ws = FakeSocket.last;
		ws.open(maxData);

		const writer = (await session.createUnidirectionalStream()).getWriter();
		const write = writer.write(new Uint8Array(limit === "stream" ? 1_000_001 : 5)).catch((error) => error);
		await new Promise((resolve) => setTimeout(resolve, 20));

		const reason = new Error("changed my mind");
		await writer.abort(reason);
		expect(await write).toBe(reason);

		const sent = ws.sent.reduce((n, frame) => n + (frame.type === "stream" ? frame.data.byteLength : 0), 0);
		const id = Stream.Id.create(0n, Stream.Dir.Uni, false);
		expect(ws.sent.filter((frame) => frame.type === "reset_stream")).toEqual([
			{ type: "reset_stream", id, code: VarInt.from(0), finalSize: BigInt(sent) },
		]);
		expect(ws.sent.at(-1)?.type).toBe("reset_stream");
		session.close();
	});
}

test("streams that arrive after the app cancelled the incoming ones are refused", async () => {
	const session = new Session("https://example.test", {
		config: { maxData: 8n, maxStreamsBidi: 1n, maxStreamsUni: 1n },
	});
	const ws = FakeSocket.last;
	ws.open();
	await session.incomingUnidirectionalStreams.cancel();
	await session.incomingBidirectionalStreams.cancel();
	ws.sent = [];
	const code = VarInt.from(0);
	const reset = (id: Stream.Id): Frame.Any => ({ type: "reset_stream", id, code, finalSize: 0n });

	// STREAM first. The slot comes back at the FIN, the data at once.
	const uni = (index: bigint) => Stream.Id.create(index, Stream.Dir.Uni, true);
	ws.receive(0n, "12345", false);
	expect(ws.sent).toEqual([
		{ type: "stop_sending", id: uni(0n), code },
		{ type: "max_data", max: 13n },
	]);
	ws.sent = [];
	ws.receive(0n, "", true);
	expect(ws.sent).toEqual([{ type: "max_streams_uni", max: 2n }]);

	// STREAM with FIN, then RESET_STREAM, as the only frame.
	ws.sent = [];
	ws.receive(1n, "", true);
	ws.deliver(reset(uni(2n)));
	expect(ws.sent).toEqual([
		{ type: "stop_sending", id: uni(1n), code },
		{ type: "max_streams_uni", max: 3n },
		{ type: "stop_sending", id: uni(2n), code },
		{ type: "max_streams_uni", max: 4n },
	]);

	// STOP_SENDING first, on a bidi stream: both halves are refused.
	ws.sent = [];
	const bidi = Stream.Id.create(0n, Stream.Dir.Bi, true);
	ws.deliver({ type: "stop_sending", id: bidi, code: VarInt.from(7) });
	expect(ws.sent).toEqual([{ type: "stop_sending", id: bidi, code }, reset(bidi)]);
	ws.sent = [];
	ws.deliver(reset(bidi));
	expect(ws.sent).toEqual([{ type: "max_streams_bidi", max: 2n }]);
	session.close();
});

for (const violation of ["stream limit", "local close"]) {
	test(`nothing follows CONNECTION_CLOSE after a ${violation}`, async () => {
		const session = new Session("https://example.test", { config: { maxData: 8n, maxStreamsUni: 1n } });
		const ws = FakeSocket.last;
		ws.open();
		const writer = (await session.createUnidirectionalStream()).getWriter();
		ws.bufferedAmount = 1 << 20; // the write waits for the socket to drain
		writer.write(new Uint8Array(1)).catch(() => {});
		await new Promise((resolve) => setTimeout(resolve, 20));

		if (violation === "local close") session.close({ closeCode: 1002 });
		else ws.receive(1n, "123456", false); // enough to return the window, were it discarded

		ws.receive(0n, "123456", true);
		ws.receive(0n, "123456789", true); // over the connection window
		session.close();
		ws.bufferedAmount = 0;
		await new Promise((resolve) => setTimeout(resolve, 20));
		expect(ws.sent.map((frame) => frame.type)).toEqual(["transport_parameters", "connection_close"]);
		expect((await session.closed).closeCode).toBe(1002);
		await expect(session.createBidirectionalStream()).rejects.toThrow("Connection closed");
	});
}

test("abort() of an idle stream sends RESET_STREAM once", async () => {
	const session = new Session("https://example.test");
	const ws = FakeSocket.last;
	ws.open();
	const writer = (await session.createUnidirectionalStream()).getWriter();
	await writer.abort();
	expect(ws.sent.map((frame) => frame.type)).toEqual(["transport_parameters", "reset_stream"]);
	session.close();
});

test("abort() right after close() sends nothing after the FIN", async () => {
	const session = new Session("https://example.test");
	const ws = FakeSocket.last;
	ws.open();

	const writer = (await session.createUnidirectionalStream()).getWriter();
	await writer.write(new Uint8Array(1));
	const closed = writer.close();
	const aborted = writer.abort();
	await closed;
	await aborted;
	expect(ws.sent.map((frame) => frame.type)).toEqual(["transport_parameters", "stream", "stream"]);
	session.close();
});

for (const version of ["qmux-00", "webtransport"] as const) {
	for (const type of ["stream", "reset_stream", "stop_sending"] as const) {
		test(`${type} on a stream of the wrong direction ends the session (${version})`, async () => {
			const session = version === "qmux-00" ? new Session("https://example.test") : legacySession();
			const ws = FakeSocket.last;
			if (version === "qmux-00") ws.open();
			await session.createUnidirectionalStream();

			// Only we can send on our own uni stream, and only the peer on its own.
			const id = Stream.Id.create(0n, Stream.Dir.Uni, type === "stop_sending");
			const code = VarInt.from(7);
			ws.deliver(type === "stream" ? { type, id, data: new Uint8Array(1), fin: false } : { type, id, code });
			expect(ws.sent.at(-1)?.type).toBe("connection_close");
			expect((await session.closed).closeCode).toBe(1002);
		});
	}
}

test("a write or close that waits when the session closes is rejected", async () => {
	const session = new Session("https://example.test");
	const ws = FakeSocket.last;
	ws.open();

	const writing = (await session.createUnidirectionalStream()).getWriter();
	const closing = (await session.createUnidirectionalStream()).getWriter();
	ws.bufferedAmount = 1 << 20; // both wait for the socket to drain
	const results = Promise.allSettled([writing.write(new Uint8Array(1)), closing.close()]);
	await new Promise((resolve) => setTimeout(resolve, 20));

	session.close({ closeCode: 7, reason: "bye" });
	const reason = new Error("Connection closed: 7 bye");
	expect(await results).toEqual([
		{ status: "rejected", reason },
		{ status: "rejected", reason },
	]);
});

test("the peer's close code and reason reach the app", async () => {
	const session = new Session("https://example.test");
	const ws = FakeSocket.last;
	ws.open(0n);

	const writer = (await session.createUnidirectionalStream()).getWriter();
	const write = writer.write(new Uint8Array(1)).catch((error) => error); // waits for credit
	ws.deliver({ type: "connection_close", code: VarInt.from(7), reason: "bye" });

	ws.deliver({ type: "connection_close", code: VarInt.from(8), reason: "again" });

	expect(await session.closed).toEqual({ closeCode: 7, reason: "bye" });
	expect(await write).toEqual(new Error("Connection closed: 7 bye"));
	await expect(session.createUnidirectionalStream()).rejects.toThrow("Connection closed: 7 bye");
});

for (const dir of ["bidi", "uni"]) {
	test(`a ${dir} stream that gets its credit as the session closes sends nothing`, async () => {
		for (let ticks = 0; ticks < 8; ticks++) {
			const session = new Session("https://example.test");
			const ws = FakeSocket.last;
			ws.open();
			const create = async () =>
				dir === "uni"
					? session.createUnidirectionalStream()
					: (await session.createBidirectionalStream()).writable;
			await create();
			if (dir === "uni") await create(); // the limit is 2
			const waiting = create();
			await new Promise((resolve) => setTimeout(resolve, 0));

			ws.deliver({ type: `max_streams_${dir as "uni" | "bidi"}`, max: 3n });
			for (let tick = 0; tick < ticks; tick++) await Promise.resolve();
			session.close();

			const write = waiting.then((writable) => writable.getWriter().write(new Uint8Array(1)));
			await expect(write).rejects.toThrow("Connection closed");
			expect(ws.sent.at(-1)?.type).toBe("connection_close");
		}
	});
}
