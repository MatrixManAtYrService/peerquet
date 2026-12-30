{
  description = "SQL over Parquet files fetched from a WebRTC peer swarm";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";
    rust-overlay.url = "github:oxalica/rust-overlay";
    rust-overlay.inputs.nixpkgs.follows = "nixpkgs";
  };

  outputs = { self, nixpkgs, rust-overlay }:
    let
      systems = [ "aarch64-darwin" "x86_64-darwin" "x86_64-linux" "aarch64-linux" ];
      forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f (import nixpkgs {
        inherit system;
        overlays = [ rust-overlay.overlays.default ];
      }));
      # The toolchain rustup users get from rust-toolchain.toml.
      toolchain = pkgs: pkgs.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml;
      # zstd is C: building it for wasm32 needs a clang that targets wasm
      # (Apple's doesn't) and an archiver that writes wasm objects.
      wasmCc = pkgs: {
        CC_wasm32_unknown_unknown = "${pkgs.llvmPackages.clang-unwrapped}/bin/clang";
        AR_wasm32_unknown_unknown = "${pkgs.llvmPackages.bintools-unwrapped}/bin/llvm-ar";
      };
      # Every dev command is `cargo xtask <name>`; these are the same commands
      # under short names.
      # One version for the crates, the scripts and a release's tag.
      version = (builtins.fromTOML (builtins.readFile ./Cargo.toml)).workspace.package.version;
      commands = pkgs: map
        (name: pkgs.writeShellScriptBin name ''exec cargo xtask ${name} "$@"'')
        [ "dist" "dev" "fixtures" "check" ];
    in
    {
      # For Nix users, per system:
      #   default (also: cli)  the `peerquet` binary with the demo page beside
      #                        it (share/peerquet/site), which `peerquet serve`
      #                        serves by default
      #   engine               the wasm module and its JS glue, alone
      #   ui                   ui/'s scripts with the engine beside them
      #                        (engine/): what a page needs, and no Rust
      #   ui-js                ui/'s scripts and their types alone, for an app
      #                        that builds its own wasm module around the engine
      #   ui-tarball           `ui` as the archive a release carries
      packages = forAllSystems (pkgs:
        let
          rustPlatform = pkgs.makeRustPlatform { cargo = toolchain pkgs; rustc = toolchain pkgs; };
          fs = pkgs.lib.fileset;
        in
        rec {
          default = rustPlatform.buildRustPackage ({
            pname = "peerquet";
            inherit version;
            # Only what cargo reads, so that a change to ui/, the documents
            # or this file compiles no Rust.
            src = fs.toSource {
              root = ./.;
              fileset = fs.unions [ ./Cargo.toml ./Cargo.lock ./rust-toolchain.toml ./.cargo ./crates ./xtask ./web ];
            };
            cargoLock.lockFile = ./Cargo.lock;
            nativeBuildInputs = [ pkgs.makeWrapper ];
            buildPhase = ''
              runHook preBuild
              cargo xtask dist
              cargo build --release --package peerquet-cli
              runHook postBuild
            '';
            doCheck = false; # `nix develop -c check` runs the tests
            installPhase = ''
              runHook preInstall
              install -Dm755 target/release/peerquet $out/bin/peerquet
              mkdir -p $out/share/peerquet
              cp -r dist $out/share/peerquet/site
              wrapProgram $out/bin/peerquet --set-default PEERQUET_SITE $out/share/peerquet/site
              runHook postInstall
            '';
          } // wasmCc pkgs);
          cli = default;
          engine = pkgs.runCommand "peerquet-engine-${version}" { } ''
            cp -r ${default}/share/peerquet/site/pkg $out
          '';
          ui-js = pkgs.stdenvNoCC.mkDerivation {
            pname = "peerquet-ui-js";
            inherit version;
            src = ./ui;
            nativeBuildInputs = [ pkgs.typescript ];
            buildPhase = "tsc";
            installPhase = "cp -r dist $out";
          };
          # loadEngine() looks for the engine there.
          ui = pkgs.runCommand "peerquet-ui-${version}" { } ''
            cp -r ${ui-js} $out
            chmod u+w $out
            cp -r ${engine} $out/engine
          '';
          ui-tarball = pkgs.runCommand "peerquet-ui-${version}.tar.gz" { } ''
            tar -czf $out --dereference --transform 's,^\.,peerquet-ui-${version},' -C ${ui} .
          '';
        });

      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell ({
          packages = [ (toolchain pkgs) pkgs.typescript pkgs.nodejs ] ++ commands pkgs;
          shellHook = ''
            echo "commands: dist | dev | fixtures | check   (each is: cargo xtask <name>)"
            echo "in ui/:   tsc (build into ui/dist) | tsc --noEmit (check) | tsc --watch"
          '';
        } // wasmCc pkgs);
      });
    };
}
