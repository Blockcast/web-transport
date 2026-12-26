import { expect, test } from "bun:test";
import * as Frame from "../src/frame.ts";
import Session from "../src/session.ts";
import * as Stream from "../src/stream.ts";

class FakeSocket {
	static last: FakeSocket;
	protocol = "qmux-00";
	bufferedAmount = 0;
	sent: Frame.Any[] = [];
	onopen?: () => void;
	onmessage?: (event: { data: ArrayBuffer }) => void;

	constructor() {
		FakeSocket.last = this;
	}

	send(data: Uint8Array) {
		const frame = Frame.decode(data, "qmux-00");
		if (frame) this.sent.push(frame);
	}

	close() {}

	receive(index: bigint, data: string, fin: boolean) {
		const id = Stream.Id.create(index, Stream.Dir.Uni, true);
		const bytes = Frame.encode({ type: "stream", id, data: new TextEncoder().encode(data), fin }, "qmux-00");
		this.onmessage?.({ data: new Uint8Array(bytes).buffer });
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
