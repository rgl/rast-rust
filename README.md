# About

Run a command as a scheduled task.

## Develop

Build and run the debug version:

```powershell
cargo run whoami /all
```

## Release

Build the release version:

```powershell
cargo metadata | jq
cargo build --release --verbose
```

Execute:

```powershell
.\target\release\rast.exe whoami /all
```
