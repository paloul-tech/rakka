# What an MCP server says is taken out before rmcp logs it (issue #367)

Date: 2026-12-31. Owner: option 1, on a local branch. Branch `mcp-logs-367` off
main `ca99f8b2`. No plan document, as with #364.

## The problem

Rakka never logs a credential or a server's text. The `rmcp` library under
`rakka-agent-mcp` does: at `ERROR` the text of an answer it cannot use, and at
`INFO` a server's notifications and instructions. A gateway's error page can
repeat the request's headers, and then the bearer token is in the log.

## Goals

- Over HTTP, no error page or other answer that is not MCP, and nothing it
  repeats, at any level. A child process is sent no credential.
- No notification's text or instructions above `DEBUG`.
- Every call ends as it did, with the same errors and codes.

**Not goals:** what rmcp logs at `DEBUG` and `TRACE` of well-formed MCP, and a
newer rmcp.

## Approaches

- **Clean what rmcp is handed (the owner's pick).** rmcp works in tasks of its
  own, so #364's silent subscriber cannot reach it, but Rakka hands it the HTTP
  client and the transport.
- **The same, with arguments and answers swapped for placeholders.** It clears
  `TRACE` too, and puts code around every call. rmcp reads some errors' data to
  agree on a version, so it has to know which to leave.
- **Upgrade rmcp to 3.17.1.** Its `ERROR` line stays for an answer that is not
  MCP, so the first is needed anyway. It sends cancellations of its own, which
  breaks a deadline test. A piece of work by itself.

## The design

`quiet.rs` has two wrappers, for every session:

- `QuietClient`, around the deployment's HTTP client. Every error keeps its
  variant, which is what rmcp decides by, and loses the server's text. The
  client's own error becomes text, with addresses cut after the host and the
  credential replaced. An operator still reads "connection refused" and where.
- `QuietTransport`, around the HTTP transport or a child process. It drops
  notifications, requests made before the handshake, and later errors without an
  id, all of which rmcp would only log. It takes out of the handshake's answer
  what Rakka does not use.

One notification is passed on: that the tool list changed. It has no text rmcp
logs. rmcp keeps a session's pages until it hears that, and a listing that
reads one cursor twice depends on it. The review found this.

Reading rmcp's source for this found lines the first measurement had not:

- An unreachable server's address, whose query can hold a key.
- A request before the handshake, and the name of an unknown method, at `WARN`.
- A version that is no version, and a server's own description and settings, at
  `INFO`.

A server whose name has the credential in it is refused by the sync. So Rakka
keeps the name as it was sent, and gives rmcp a copy without the credential.

Errors inside an event stream are left as they are. rmcp knows an event that is
too large by the error's type, and none of them has a server's text.

## What still reaches a log

The catalogue lists it. Above `DEBUG` it is names and ids the server chose, and
an unexpected `Content-Type`. At `DEBUG` and `TRACE` it is well-formed MCP and a
child's stray lines. rmcp logs those from what it needs, or before the wrapper
is asked. A server that repeats the credential in one of them, most likely in an
MCP error, still puts it in the log.

## Proofs

`tests/server_text_in_logs.rs` plays servers by hand, since the test kit's fake
is rmcp too, and logs in the same process.

1. Ten kinds of bad answer, to the handshake and to a call: no server text
   above `DEBUG`, and the token in no line at any level.
2. A call that goes well, on the new handshake, the old one, and a child
   process, by a server that says all it can: none of it above `DEBUG`.
3. A name or a version with the credential in it is refused as before, and is
   not logged. A version that is none is not either.
4. A server that is down: the host is in the log, and the key is not.
5. Every error the wrapper changes, by unit test, with its variant kept.
6. A child's requests after the handshake are answered, a list that changed is
   read again, and a handshake refused without an id is tried the old way at
   once.

Each piece was switched off in turn, and a test failed each time. The review
also played 68 server behaviours against this and against main, and compared how
they ended.
