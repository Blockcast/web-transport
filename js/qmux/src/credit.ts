/** Tracks used/max credit for flow control.
 *
 * Mirrors the Rust `Credit` struct. Callers can synchronously try to claim
 * credit, or await until credit becomes available. Calling `close()` causes
 * pending and future `claim()` calls to reject.
 */
export class Credit {
	#used: bigint;
	#max: bigint;
	#released = 0n;
	#closed = false;
	#waiters: Array<{ resolve: () => void; reject: (err: Error) => void }> = [];

	constructor(max: bigint) {
		this.#used = 0n;
		this.#max = max;
	}

	/** Try to claim up to `limit` units. Returns amount claimed (0n if none available). */
	tryClaim(limit: bigint): bigint {
		if (limit === 0n) return 0n;
		const available = this.#max - this.#used;
		if (available <= 0n) return 0n;
		const claimed = limit < available ? limit : available;
		this.#used += claimed;
		return claimed;
	}

	/** Claim up to `limit` units, waiting until credit is available.
	 *  Rejects if the credit has been closed, or with the reason of an aborted `signal`,
	 *  which is seen once `wake` is called. Returns 0n for zero-limit requests. */
	async claim(limit: bigint, signal?: AbortSignal): Promise<bigint> {
		if (limit === 0n) return 0n;

		while (true) {
			signal?.throwIfAborted();
			if (this.#closed) throw new Error("closed");

			const claimed = this.tryClaim(limit);
			if (claimed > 0n) return claimed;

			await new Promise<void>((resolve, reject) => {
				this.#waiters.push({ resolve, reject });
			});
		}
	}

	/** Return previously claimed credit (for rollback). */
	release(amount: bigint): void {
		this.#used = this.#used > amount ? this.#used - amount : 0n;
		this.#wake();
	}

	/** Increase the max. Returns false if new_max < current max. */
	increaseMax(newMax: bigint): boolean {
		if (newMax < this.#max) return false;
		if (newMax === this.#max) return true;
		this.#max = newMax;
		this.#wake();
		return true;
	}

	/** Close the credit, rejecting all pending and future `claim()` calls. */
	close(): void {
		this.#closed = true;
		const waiters = this.#waiters;
		this.#waiters = [];
		const err = new Error("closed");
		for (const { reject } of waiters) reject(err);
	}

	/** Make waiting `claim()` calls check their signal again. */
	wake(): void {
		this.#wake();
	}

	/** Set used to max(used, value). Returns false if value > max (flow control violation). */
	receiveUpTo(value: bigint): boolean {
		if (value > this.#max) return false;
		if (value > this.#used) this.#used = value;
		return true;
	}

	/** Report that `len` units have been consumed.
	 *  Returns the new max if a window update should be sent, or null otherwise. */
	consume(len: bigint): bigint | null {
		this.#released += len;

		// Send a window update when: used + 2*released > max
		if (this.#used + 2n * this.#released > this.#max) {
			const newMax = this.#max + this.#released;
			this.#max = newMax;
			this.#released = 0n;
			this.#wake();
			return newMax;
		}
		return null;
	}

	/** Get current available credit (max - used). */
	get available(): bigint {
		const avail = this.#max - this.#used;
		return avail > 0n ? avail : 0n;
	}

	/** Get the current max value. */
	get max(): bigint {
		return this.#max;
	}

	/** Get the current used value. */
	get used(): bigint {
		return this.#used;
	}

	#wake(): void {
		const waiters = this.#waiters;
		this.#waiters = [];
		for (const { resolve } of waiters) resolve();
	}
}

/** Which of the peer's stream indices have been used.
 *
 * Mirrors the Rust `UsedIds`. Stays within the stream limit, because an unused index gives no credit back.
 */
export class UsedIds {
	#next = 0n;
	/** Unused ranges below `#next`, as `[start, end)`. */
	#skipped: [bigint, bigint][] = [];

	/** True the first time `index` is named. */
	firstUse(index: bigint): boolean {
		if (index >= this.#next) {
			if (index > this.#next) this.#skipped.push([this.#next, index]);
			this.#next = index + 1n;
			return true;
		}
		const i = this.#skipped.findIndex(([start, end]) => start <= index && index < end);
		const range = this.#skipped[i];
		if (!range) return false;
		const [start, end] = range;
		const rest: [bigint, bigint][] = [];
		if (start < index) rest.push([start, index]);
		if (index + 1n < end) rest.push([index + 1n, end]);
		this.#skipped.splice(i, 1, ...rest);
		return true;
	}
}
