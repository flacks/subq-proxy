{
  lib,
  rustPlatform,
  blood,
}:
rustPlatform.buildRustPackage {
  pname = "subq-proxy";
  version = "0.2.0";
  src = lib.fileset.toSource {
    root = ./.;
    fileset = lib.fileset.unions [
      ./Cargo.toml
      ./Cargo.lock
      ./build.rs
      ./LICENSE
      ./src
      ./tests
      ./codex
      ./policy
    ];
  };
  nativeBuildInputs = [ blood ];
  cargoLock.lockFile = ./Cargo.lock;
  preBuild = ''
    export HOME="$TMPDIR/home"
    mkdir -p "$HOME"
  '';
  preCheck = ''
    (cd policy && blood test)
  '';
  postInstall = ''
    install -Dm644 -t "$out/share/subq-proxy/codex" codex/subq-savant.{config.toml,json}
  '';
  meta = {
    description = "Stateless SubQ gateway with Blood request policy and Rust transport";
    license = lib.licenses.mit;
    mainProgram = "subq-proxy";
    platforms = [ "x86_64-linux" ];
  };
}
