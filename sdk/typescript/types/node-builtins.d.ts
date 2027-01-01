// Minimal ambient type definitions for Node 22+ built-in modules used by SDK programs,
// the local test harness (`src/testing/mock-server.ts`) and `test/*.test.ts`.
// Keeping `"types": []` in `tsconfig.json` ensures zero dependency on `node_modules`
// for `tsc --noEmit` while never polluting consumer workspaces.

declare module "node:http" {
  export interface IncomingHttpHeaders {
    [header: string]: string | string[] | undefined;
  }

  export interface IncomingMessage {
    method?: string;
    url?: string;
    headers: IncomingHttpHeaders;
    on(event: "data", listener: (chunk: Uint8Array | string) => void): this;
    on(event: "end", listener: () => void): this;
    on(event: "error", listener: (err: Error) => void): this;
    on(event: "close", listener: () => void): this;
  }

  export interface ServerResponse {
    statusCode: number;
    writableEnded: boolean;
    setHeader(name: string, value: string | number | readonly string[]): this;
    writeHead(
      statusCode: number,
      headers?: Record<string, string | number | readonly string[]>,
    ): this;
    write(chunk: string | Uint8Array): boolean;
    end(chunk?: string | Uint8Array): this;
    flushHeaders?(): void;
  }

  export interface AddressInfo {
    address: string;
    family: string;
    port: number;
  }

  export interface Server {
    listen(port?: number, hostname?: string, callback?: () => void): this;
    address(): AddressInfo | string | null;
    close(callback?: (err?: Error) => void): this;
    closeAllConnections?(): void;
    on(event: "error", listener: (err: Error) => void): this;
  }

  export type RequestListener = (
    req: IncomingMessage,
    res: ServerResponse,
  ) => void | Promise<void>;

  export function createServer(requestListener?: RequestListener): Server;
}

declare module "node:test" {
  export interface TestContext {
    name: string;
    diagnostic(message: string): void;
  }

  export type TestFn = (t: TestContext) => void | Promise<void>;

  export function describe(name: string, fn: () => void | Promise<void>): void;
  export function test(name: string, fn: TestFn): void;
  export function it(name: string, fn: TestFn): void;
  export function before(fn: () => void | Promise<void>): void;
  export function after(fn: () => void | Promise<void>): void;
  export function beforeEach(fn: () => void | Promise<void>): void;
  export function afterEach(fn: () => void | Promise<void>): void;
}

declare module "node:assert/strict" {
  export function ok(value: unknown, message?: string | Error): asserts value;
  export function equal<T>(actual: unknown, expected: T, message?: string | Error): asserts actual is T;
  export function notEqual(actual: unknown, expected: unknown, message?: string | Error): void;
  export function deepEqual<T>(actual: unknown, expected: T, message?: string | Error): asserts actual is T;
  export function match(value: string, regExp: RegExp, message?: string | Error): void;
  export function doesNotMatch(value: string, regExp: RegExp, message?: string | Error): void;
  export function throws(
    fn: () => unknown,
    error?: RegExp | Function | Record<string, unknown>,
    message?: string | Error,
  ): void;
  export function rejects(
    asyncFn: (() => Promise<unknown>) | Promise<unknown>,
    error?: RegExp | Function | Record<string, unknown>,
    message?: string | Error,
  ): Promise<void>;
  export function fail(message?: string | Error): never;
}

declare module "node:child_process" {
  export function execFile(
    file: string, args: string[], options: { env: Record<string, string>; timeout: number },
    callback: (err: { code?: string | number } | null, stdout: string, stderr: string) => void,
  ): void;
}
declare module "node:process" {
  export const execPath: string;
  export const env: Record<string, string | undefined>;
  export function exit(code: number): never;
  interface OutputStream { write(data: string, callback?: () => void): boolean }
  export const stdout: OutputStream;
  export const stderr: OutputStream;
}
declare module "node:os" {
  export function tmpdir(): string;
}
declare module "node:fs" {
  export function readFileSync(path: string, encoding: "utf8"): string;
  export function mkdtempSync(prefix: string): string;
  export function rmSync(path: string, options: { recursive: boolean }): void;
  export function writeFileSync(path: string, value: string): void;
}
