import { useEffect, useState, type FormEvent } from "react";

// The credential lives in this tab only: closing the tab signs out.
const STORAGE_KEY = "chaski.credential";
const SIGN_IN_REQUIRED = "chaski:sign-in-required";

const plainFetch = window.fetch.bind(window);

function sameOrigin(input: RequestInfo | URL): boolean {
  const url = input instanceof Request ? input.url : String(input);
  return new URL(url, window.location.href).origin === window.location.origin;
}

/** Event routes answer 401 to the administrator token by design, so they never sign anyone out. */
function isEventRoute(input: RequestInfo | URL): boolean {
  const url = input instanceof Request ? input.url : String(input);
  return /^\/v1\/namespaces\/[^/]+\/streams\/[^/]+\/(events|subscribe)$/.test(
    new URL(url, window.location.href).pathname
  );
}

function withCredential(init: RequestInit | undefined, credential: string): RequestInit {
  const headers = new Headers(init?.headers);
  if (!headers.has("Authorization")) headers.set("Authorization", `Bearer ${credential}`);
  return { ...init, headers };
}

/** Adds the credential to every same-origin request, and to no other. */
export function installAuth() {
  window.fetch = async (input, init) => {
    if (!sameOrigin(input)) return plainFetch(input, init);
    const credential = sessionStorage.getItem(STORAGE_KEY);
    const res = await plainFetch(input, credential ? withCredential(init, credential) : init);
    if (res.status === 401 && !isEventRoute(input)) {
      sessionStorage.removeItem(STORAGE_KEY);
      window.dispatchEvent(new Event(SIGN_IN_REQUIRED));
    }
    return res;
  };
}

/** Reads server-sent events with `fetch`, because `EventSource` cannot send a credential. */
export function openEventStream(
  url: string,
  onMessage: (data: string) => void,
  onError: (message: string) => void
): () => void {
  const controller = new AbortController();
  const read = async () => {
    const res = await fetch(url, {
      headers: { Accept: "text/event-stream" },
      signal: controller.signal,
    });
    if (!res.ok || !res.body) throw new Error(`HTTP ${res.status}`);
    const reader = res.body.pipeThrough(new TextDecoderStream()).getReader();
    let buffer = "";
    for (;;) {
      const { done, value } = await reader.read();
      if (done) return;
      buffer += value;
      const frames = buffer.split(/\r?\n\r?\n/);
      buffer = frames.pop() ?? "";
      for (const frame of frames) {
        const data = frame
          .split(/\r?\n/)
          .filter((line) => line.startsWith("data:"))
          .map((line) => line.slice(5).replace(/^ /, ""))
          .join("\n");
        if (data) onMessage(data);
      }
    }
  };
  const run = async () => {
    while (!controller.signal.aborted) {
      try {
        await read();
      } catch (err) {
        if (controller.signal.aborted) return;
        const message = (err as Error).message;
        onError(message);
        // A refused credential will not start working on its own.
        if (/^HTTP 4/.test(message)) return;
      }
      await new Promise((resolve) => setTimeout(resolve, 2000));
    }
  };
  void run();
  return () => controller.abort();
}

export function AuthGate({ children }: { children: React.ReactNode }) {
  const [required, setRequired] = useState(false);
  const [signedIn, setSignedIn] = useState(() => sessionStorage.getItem(STORAGE_KEY) !== null);
  const [credential, setCredential] = useState("");
  const [error, setError] = useState("");
  const [session, setSession] = useState(0);

  useEffect(() => {
    const onRequired = () => {
      setSignedIn(false);
      setRequired(true);
    };
    window.addEventListener(SIGN_IN_REQUIRED, onRequired);
    void fetch("/admin/v1/overview").catch(() => {});
    return () => window.removeEventListener(SIGN_IN_REQUIRED, onRequired);
  }, []);

  const signIn = async (e: FormEvent) => {
    e.preventDefault();
    setError("");
    try {
      const value = credential.trim();
      const res = await plainFetch("/admin/v1/overview", withCredential(undefined, value));
      if (!res.ok) {
        setError(
          res.status === 401 || res.status === 403
            ? "This credential is invalid or is not an administrator."
            : `The broker answered HTTP ${res.status}.`
        );
        return;
      }
      sessionStorage.setItem(STORAGE_KEY, value);
      setCredential("");
      setRequired(false);
      setSignedIn(true);
      setSession((n) => n + 1);
    } catch (err) {
      setError((err as Error).message);
    }
  };

  const signOut = () => {
    sessionStorage.removeItem(STORAGE_KEY);
    setSignedIn(false);
    setRequired(true);
  };

  if (required) {
    return (
      <main className="sign-in">
        <form className="card" onSubmit={signIn}>
          <h1>Sign in to Chaski</h1>
          <label htmlFor="credential">Administrator token or API key</label>
          <input
            id="credential"
            type="password"
            autoComplete="off"
            autoFocus
            required
            value={credential}
            onChange={(e) => setCredential(e.target.value)}
          />
          <p>
            To read event contents, use an API key with the admin role. The administrator token
            manages the broker but cannot read streams.
          </p>
          {error && <p role="alert">{error}</p>}
          <button className="btn btn-primary" type="submit">
            Sign in
          </button>
        </form>
      </main>
    );
  }
  return (
    <>
      <div key={session}>{children}</div>
      {signedIn && (
        <button className="btn sign-out" type="button" onClick={signOut}>
          Sign out
        </button>
      )}
    </>
  );
}
