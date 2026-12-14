import type { Readable } from "node:stream";

/** Own a Node readable with the standard emitClose behavior.
 *
 * fetch may settle before it finishes consuming a request body. destroy()
 * requests cleanup; close is the completion boundary for an fs.ReadStream.
 * Nested generators must own their file sources too: an outer close alone
 * does not prove that the inner descriptor has finished closing.
 */
export function ownReadable<T extends Readable>(stream: T) {
  const closed = stream.closed
    ? Promise.resolve()
    : new Promise<void>((resolve) => stream.once("close", resolve));
  let closing = false;
  let failure: Error | undefined;
  const observeError = (error: Error) => {
    if (!closing) failure ??= error;
  };
  stream.on("error", observeError);
  let cleanup: Promise<void> | undefined;
  return {
    stream,
    throwIfFailed() {
      if (failure) throw failure;
    },
    close(): Promise<void> {
      if (!cleanup) {
        closing = true;
        stream.destroy();
        cleanup = closed.then(() => {
          stream.off("error", observeError);
        });
      }
      return cleanup;
    },
  };
}
