export interface AsyncQueueOptions {
  /** Invoked at most once when the consumer terminates early via `return()`. */
  readonly onClose?: () => void;
  readonly onConsume?: () => void;
}

/**
 * Bounded-logic push-to-pull FIFO queue turning event callbacks into a
 * standard `AsyncIterableIterator<T>`.
 */
export class AsyncQueue<T> implements AsyncIterableIterator<T> {
  readonly #values: T[] = [];
  readonly #waiters: Array<{
    resolve: (result: IteratorResult<T>) => void;
    reject: (reason: unknown) => void;
  }> = [];
  #closed = false;
  #hasError = false;
  #error: unknown = undefined;
  #closeNotified = false;
  readonly #onClose: (() => void) | undefined;
  readonly #onConsume: (() => void) | undefined;

  constructor(options: AsyncQueueOptions = {}) {
    this.#onClose = options.onClose;
    this.#onConsume = options.onConsume;
  }

  get closed(): boolean {
    return this.#closed || this.#hasError;
  }

  get bufferedCount(): number {
    return this.#values.length;
  }

  /** Push a value into the queue, immediately resolving the oldest waiting consumer if present. */
  push(value: T): void {
    if (this.#closed || this.#hasError) return;
    const waiter = this.#waiters.shift();
    if (waiter) {
      this.#onConsume?.();
      waiter.resolve({ value, done: false });
    } else {
      this.#values.push(value);
    }
  }

  /** Signal clean EOF; drains all pending consumers with `{ done: true }`. */
  close(): void {
    if (this.#closed || this.#hasError) return;
    this.#closed = true;
    while (this.#waiters.length > 0) {
      this.#waiters.shift()!.resolve({ value: undefined as unknown as T, done: true });
    }
  }

  /** Signal terminal failure; rejects all pending consumers and clears buffered items. */
  fail(error: unknown): void {
    if (this.#closed || this.#hasError) return;
    this.#hasError = true;
    this.#error = error;
    this.#values.length = 0;
    while (this.#waiters.length > 0) {
      this.#waiters.shift()!.reject(error);
    }
  }

  next(): Promise<IteratorResult<T>> {
    if (this.#values.length > 0) {
      const value = this.#values.shift()!;
      this.#onConsume?.();
      return Promise.resolve({ value, done: false });
    }
    if (this.#hasError) {
      return Promise.reject(this.#error);
    }
    if (this.#closed) {
      return Promise.resolve({ value: undefined as unknown as T, done: true });
    }
    return new Promise<IteratorResult<T>>((resolve, reject) => {
      this.#waiters.push({ resolve, reject });
    });
  }

  /** Invoked automatically when a `for await...of` consumer exits early via `break` or `return`. */
  return(): Promise<IteratorResult<T>> {
    // Early termination discards buffered values; next() after return()
    // must not keep delivering them.
    this.#values.length = 0;
    this.close();
    this.#notifyClose();
    return Promise.resolve({ value: undefined as unknown as T, done: true });
  }

  /** Terminate iteration with an error and release the producer-side resources. */
  throw(error?: unknown): Promise<IteratorResult<T>> {
    if (this.#closed || this.#hasError) {
      // Already terminal: resolving avoids an unhandled rejection for
      // callers (e.g. for-await) that ignore the returned promise.
      this.#notifyClose();
      return Promise.resolve({ value: undefined as unknown as T, done: true });
    }
    this.fail(error);
    this.#notifyClose();
    return Promise.reject(error);
  }

  #notifyClose(): void {
    if (this.#closeNotified) return;
    this.#closeNotified = true;
    try {
      this.#onClose?.();
    } catch {
      // Isolate consumer cleanup callback errors.
    }
  }

  [Symbol.asyncIterator](): AsyncIterableIterator<T> {
    return this;
  }
}
