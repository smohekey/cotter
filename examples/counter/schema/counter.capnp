@0xc0c0c0c0c0c00001;

# The application's own protocol. cotter never reads this file: it moves the capability that
# implements `App` across `backplane.app()` and leaves everything here to the application.
#
# The session id is supplied by the client because addressing is the application's business; the
# framework's only part is that `cotter_server::Sessions` can tell whether the session exists and
# can serialise its handlers.

interface App {
  # Adds `by` to the counter this application keeps for `sessionId`.
  bump @0 (sessionId :UInt64, by :UInt32) -> (value :UInt64);
  # Reads the counter without changing it.
  value @1 (sessionId :UInt64) -> (value :UInt64);
}
