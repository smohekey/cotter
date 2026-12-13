@0xb9c0e1f2a3d40001;

# cotter's complete wire surface: session lifecycle, and nothing about the application's messages.
#
# Composition rule. cotter never describes or inspects an application's protocol. The application's
# root capability is handed out by `backplane.app()` as an untyped `Capability` — cotter moves it
# and cannot read it — and the application casts it back to its own type on the far side.
# Everything an application wants its clients to do, including giving sessions names, is that
# capability's business. cotter guarantees only that a session's id stays stable for its lifetime.
#
# `id` 0 in `attach` asks for a new session; any other value reattaches to a session the server
# still holds.

enum DetachReason {
  # Why cotter ended an attachment. Only outcomes cotter itself decides appear here: anything an
  # application wants its clients to know — that another client attached, that a job finished — is
  # the application's own capability calling back, not a framework notice.
  #
  # There is deliberately no `reaped`: an idle sweep only touches sessions with no attachments, and
  # a session with no attachments has no sinks to notify. A client discovers a vanished session by
  # the failed attach that follows.
  revoked @0;          # the embedding application asked cotter to end this attachment
  serverShutdown @1;   # the server is going away
}

interface LifecycleSink {
  # Lifecycle notices only. Session *content* — events, progress, output — belongs to the
  # application's own capabilities, which it hands to its clients however it likes.
  detached @0 (reason :DetachReason) -> ();
}

interface Session {
  # A live attachment. Dropping the last client reference detaches it; the session itself keeps
  # running and can be reattached by id.
  id @0 () -> (id :UInt64);
  # Releases this attachment without closing the connection, so a client can detach and keep
  # talking to the backplane.
  detach @1 () -> ();
  # Registers a sink for this attachment's lifecycle notices. The registration lasts only as long
  # as the attachment does, so a client that reattaches registers a fresh sink and the server never
  # has to prune one left behind by a disconnection.
  watch @2 (sink :LifecycleSink) -> ();
}

interface Backplane {
  # The bootstrap capability of a running cotter server.
  attach @0 (id :UInt64) -> (
    session :Session,
    created :Bool,     # true when this call minted the session rather than reattaching
  );
  # Every session the server currently holds, attached or detached.
  sessions @1 () -> (ids :List(UInt64));
  # The application's root capability for this connection, untyped here. It is the entry point
  # that exists before any session id is known: an application that wants named sessions resolves
  # a name to an id through it, and does so however it likes.
  app @2 () -> (capability :Capability);
}
