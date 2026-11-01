# Content Warning server

**Required ports opened** (UDP 5058), (UDP 5055) and (UDP 5056).


## Server started
```
name server listening on 0.0.0.0:5058
master server listening on 0.0.0.0:5055
game server listening on 0.0.0.0:5056
hosts entry: [ip address from -advertise] ns.photonengine.io
```

## Flags

| Flag | Default | Purpose |
| --- | --- | --- |
| `-advertise` | `127.0.0.1` | The IP address provided to clients. **Always set this**: it is the address the name server returns for the master/game server. Without it nobody will be able to join :c.
| `-verbose` | off | Provides one concise line per session, lobby, and event (groups repeated entries into one line per second). This is the standard debugging mode. |
| `-trace` | off | Logs every datagram, command, and message, including raw bytes. Very verbose; use only when troubleshooting wire format issues. |
| `-nameserver` / `-master` / `-game` | `:5058` / `:5055` / `:5056` | UDP listening addresses; use these if there are conflicts with other processes. |
| `-region` | `eu` | The region advertised by the name server; for display purposes only. |

## Compile
Windows
```powershell
go build -o dist\photon-server-windows-amd64.exe .\cmd\photon-server
go test ./...
```

For Linux: `GOOS=linux GOARCH=amd64 go build -o dist/photon-server-linux-amd64 ./cmd/photon-server`

For starting the server: `./photon-server-linux-amd64 -advertise <IP>`

