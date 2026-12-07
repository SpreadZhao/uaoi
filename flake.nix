{
  description = "uaoi - Use Agent On IM";
  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    naw.url = "github:SpreadZhao/NAW";
    naw.inputs.nixpkgs.follows = "nixpkgs";
    home-manager.url = "github:nix-community/home-manager";
    home-manager.inputs.nixpkgs.follows = "nixpkgs";
  };
  outputs =
    {
      self,
      nixpkgs,
      naw,
      home-manager,
      ...
    }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
      ];
      each = nixpkgs.lib.genAttrs systems;
      workspace = naw.lib.mkWorkspace {
        inherit systems;
        instructions = [
          {
            targets = [
              "agents"
              "claude"
            ];
            text = ''
              # uaoi development
              uaoi is a Rust agent wrapper with an instance-owned broker, shared native runtimes, IM and agent adapters.
              Each interactive uaoi invocation is one instance. An agent runs while it has instances; the broker exits after the last instance.
              Keep platform identifiers and native agent protocols in their adapters.
              Projects configure exact creation directories and groups; agents own Bots and shared native runtimes.
              Route existing sessions by explicit topic bindings, never by cwd changes or background discovery.
              First binding follows a new live message from a never-bound session in a configured project; opening history alone does not bind.
              Telegram commands stay within the current project group; /new uses its configured directory.
              All project group members may control sessions; do not add user allowlists.
              Keep documentation, comments and CLI help in English.
              Edit the workspace instructions in flake.nix. NAW generates AGENTS.md and CLAUDE.md.
              Never run NixOS or Home Manager switch commands.
              Check cargo fmt, cargo clippy, cargo test and nix flake check.
              Keep credentials, runtime state and generated NAW files out of Git.
            '';
          }
        ];
        packages =
          pkgs: with pkgs; [
            cargo
            rustc
            rustfmt
            clippy
            rust-analyzer
            python3
            nixfmt
            git
            ripgrep
            pkg-config
          ];
      };
    in
    {
      inherit (workspace) devShells;
      packages = each (
        system:
        let
          pkgs = import nixpkgs { inherit system; };
          package = pkgs.callPackage ./nix/package.nix { };
        in
        {
          default = package;
          uaoi = package;
        }
      );
      apps = each (
        system:
        let
          app = {
            type = "app";
            program = "${self.packages.${system}.uaoi}/bin/uaoi";
            meta.description = "Use Agent On IM";
          };
        in
        {
          default = app;
          uaoi = app;
        }
      );
      homeManagerModules = {
        default = self.homeManagerModules.uaoi;
        uaoi = import ./nix/home-manager.nix self;
      };
      checks = each (
        system:
        workspace.checks.${system}
        // {
          package = self.packages.${system}.uaoi;
          home-manager = import ./nix/module-check.nix {
            inherit
              self
              home-manager
              nixpkgs
              system
              ;
          };
        }
      );
      formatter = each (system: nixpkgs.legacyPackages.${system}.nixfmt);
    };
}
