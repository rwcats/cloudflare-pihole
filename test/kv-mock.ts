/**
 * Minimal in-memory KV used by the unit tests. Not matched by the `test/*.test.ts` glob.
 */
export function createKvMock(initial: Record<string, string> = {}): KVNamespace {
  const store = new Map<string, string>(Object.entries(initial));
  let puts = 0;

  const kv = {
    async get(key: string, typeOrOptions?: unknown): Promise<string | null> {
      const value = store.get(key);
      if (value === undefined) return null;
      const type =
        typeof typeOrOptions === "string"
          ? typeOrOptions
          : ((typeOrOptions as { type?: string } | undefined)?.type ?? "text");
      if (type === "json") return JSON.parse(value) as never;
      return value;
    },
    async put(key: string, value: string): Promise<void> {
      puts += 1;
      store.set(key, value);
    },
    async delete(key: string): Promise<void> {
      store.delete(key);
    },
    async list(): Promise<{ keys: Array<{ name: string }> }> {
      return { keys: [...store.keys()].map((name) => ({ name })) };
    },
    __store: store,
    get __puts() {
      return puts;
    },
  };

  return kv as unknown as KVNamespace;
}
