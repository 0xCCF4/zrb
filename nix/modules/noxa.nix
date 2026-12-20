{ config, lib, nodes ? { }, noxaHost ? "", ... }:
with lib;
let
  cfg = config.services.zrb.client;
in
{
  imports = [ ./client.nix ./server.nix ];

  # Extend the remotes submodule with noxa client-side SSH options.
  options.services.zrb.client.remotes = mkOption {
    type = types.attrsOf (types.submodule ({ name, config, ... }:
      let
        remoteServer = nodes.${config.noxa.toNode}.services.zrb.server.${config.noxa.serverInstance};
        remoteServerKnown =
          nodes ? ${config.noxa.toNode}
          && nodes.${config.noxa.toNode}.services.zrb.server ? ${config.noxa.serverInstance}
          && remoteServer.enable;
      in
      {
        options = with types; {
          noxa = {
            enable = mkEnableOption "noxa SSH integration for this remote";
            toNode = mkOption {
              type = str;
              description = "noxa node name of the Remote.";
              example = "backup-server";
            };
            toUser = mkOption {
              type = str;
              default = "zrb";
              description = "zrb system user on the Remote. Defaults to \"zrb\"; override when the server uses a custom user.";
            };
            serverInstance = mkOption {
              type = str;
              description = "Name of the services.zrb.server instance on the Remote. Determines the config path /etc/zrb/<serverInstance>/server.toml.";
              example = "main";
            };
          };

          serverPackage = mkOption {
            type = package;
            internal = true;
            default = cfg.package;
            defaultText = literalExpression "config.services.zrb.client.package";
            description = "The zrb package that runs the SSH forced command on the Remote.";
          };
        };
        config = mkIf config.noxa.enable {
          noxa.toUser = mkIf remoteServerKnown (mkDefault remoteServer.user);
          serverPackage = mkIf remoteServerKnown (mkDefault remoteServer.package);
          host = mkDefault "zrb-${name}";
        };
      }));
  };

  # Extend the server instance submodule with a noxa auto-population toggle and
  # the discovery logic. Keeping both inside the submodule avoids the infinite
  # recursion that would arise from reading config.services.zrb.server in the
  # outer config section while also writing to it.
  options.services.zrb.server = mkOption {
    type = types.attrsOf (types.submodule ({ name, config, ... }: {
      options.noxa.enable = mkEnableOption "noxa client auto-population for server instance '${name}'";

      # When noxa.enable = true, scan every other node for zrb clients whose
      # noxa remote targets this node + instance, and populate clients.<sourceName>.allow
      # from their dataset mapping. Manual per-client config (e.g. zfsReceiveOpts)
      # merges in naturally via the NixOS submodule system.
      config = mkIf (config.noxa.enable) {
        clients = listToAttrs (concatLists (mapAttrsToList
          (clientNodeName: clientNode:
            let
              clientEnabled = clientNode.services.zrb.client.enable or false;
              clientRemotes = if clientEnabled then clientNode.services.zrb.client.remotes or { } else { };
              clientDatasets = if clientEnabled then clientNode.services.zrb.client.datasets or { } else { };
              clientSourceName = if clientEnabled then clientNode.services.zrb.client.sourceName or "" else "";
              matchingRemotes = filterAttrs
                (_: r:
                  (r ? noxa) && r.noxa.enable
                  && r.noxa.toNode == noxaHost
                  && r.noxa.serverInstance == name
                )
                clientRemotes;
            in
            if !clientEnabled || matchingRemotes == { }
            then [ ]
            else
              mapAttrsToList
                (remoteName: _:
                  nameValuePair clientSourceName {
                    allow = mapAttrsToList (_: remoteMap: remoteMap.${remoteName})
                      (filterAttrs (_: remoteMap: remoteMap ? ${remoteName}) clientDatasets);
                  }
                )
                matchingRemotes
          )
          nodes));
      };
    }));
  };

  config = mkIf cfg.enable {
    # Declare a noxa SSH grant for each noxa-enabled remote. noxa distributes
    # the ForceCommand authorized_keys entry to the Remote and the SSH client
    # config to this host.
    ssh.grants = mapAttrs'
      (remoteName: remoteCfg:
        nameValuePair "zrb-${remoteName}" {
          from = cfg.user;
          to = {
            node = remoteCfg.noxa.toNode;
            user = remoteCfg.noxa.toUser;
          };
          commands = { pkgs, ... }: [
            {
              command = pkgs.writeShellApplication {
                name = "zrb-ssh-command-entry-${remoteName}";
                text = "exec ${remoteCfg.serverPackage}/bin/zrb server --client ${cfg.sourceName} --config /etc/zrb/${remoteCfg.noxa.serverInstance}/server.toml";
              };
              passParameters = false;
            }
          ];
        }
      )
      (filterAttrs (_: r: r.noxa.enable) cfg.remotes);
  };
}
