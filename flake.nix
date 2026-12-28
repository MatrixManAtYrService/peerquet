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
      commands = pkgs: map
        (name: pkgs.writeShellScriptBin name ''exec cargo xtask ${name} "$@"'')
        [ "dist" "dev" "fixtures" "check" ];
    in
    {
      # The `peerquet` binary with the built page beside it (share/peerquet/site),
      # which `peerquet serve` serves by default.
      packages = forAllSystems (pkgs:
        let
          rustPlatform = pkgs.makeRustPlatform { cargo = toolchain pkgs; rustc = toolchain pkgs; };
        in
        {
          default = rustPlatform.buildRustPackage ({
            pname = "peerquet";
            version = "0.1.0";
            src = self;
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
        });

      devShells = forAllSystems (pkgs: {
        default = pkgs.mkShell ({
          packages = [ (toolchain pkgs) ] ++ commands pkgs;
          shellHook = ''
            echo "commands: dist | dev | fixtures | check   (each is: cargo xtask <name>)"
          '';
        } // wasmCc pkgs);
      });
    };
}
