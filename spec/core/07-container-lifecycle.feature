Feature: Instance container lifecycle and local deploy
  Every instance can run in a container of its own, built from one image "frshty-instance:latest".
  scripts/instance.py builds, checks, starts, stops, recreates and reloads the containers.
  The container entrypoint proves its SSH key and git access, then supervises frshty.py.
  scripts/deploy_local.sh merges origin/main into the shared checkout and deploys it to every container.
  scripts/auto_deploy.sh runs deploy_local.sh whenever origin/main changes.
  Source: scripts/instance.py, scripts/container_boot.py, core/ssh_keys.py, scripts/deploy_local.sh, scripts/auto_deploy.sh, scripts/systemd/frshty-ensure.timer, tests/test_instance_ensure.py, tests/test_instance_reload.py, tests/test_instance_deploy.py, tests/core/test_ssh_keys.py

  Background:
    Given the host directory "~/.frshty-containers" is the containers root
    And config "alpha.toml" has job.key "alpha"

  Rule: build makes the image from the committed HEAD only

    Scenario: Uncommitted edits never reach the image
      Given the checkout holds uncommitted edits
      When "scripts/instance.py build" runs
      Then the build context is a git archive of HEAD
      And the image is tagged "frshty-instance:latest" with the host uid, gid, home and hook dir as build arguments

  Rule: up runs one container per instance with its own mounts

    Scenario: up starts a detached container that restarts unless stopped
      When "scripts/instance.py up alpha.toml" runs
      Then any container named "frshty-alpha" is removed first
      And a container "frshty-alpha" runs with "--restart unless-stopped", "--network host" and "--init"
      And it carries the label "frshty.instance=alpha"
      And its entrypoint runs "/app/config/alpha.toml --port <port>"

    Scenario: The container environment names its own state
      When the run arguments are built for "alpha"
      Then FRSHTY_ROOT is "~/.frshty-containers/alpha/state"
      And FRSHTY_BOARD_INSTANCE and FRSHTY_PEER_SELF are "alpha"
      And FRSHTY_WORKER_COUNT defaults to 3 and FRSHTY_MAX_CONCURRENT_LLM defaults to 9
      And FRSHTY_TIMEZONE defaults to "America/Los_Angeles"
      And memory and memory-swap default to "32g"
      And /tmp is a tmpfs of 8g that allows exec

    Scenario Outline: The [container] block overrides defaults
      Given the [container] block sets <key> to <value>
      When the run arguments are built
      Then <effect>

      Examples:
        | key     | value   | effect                                       |
        | port    | 7131    | the app listens on port 7131                 |
        | workers | 2       | FRSHTY_WORKER_COUNT is 2                     |
        | llm     | 4       | FRSHTY_MAX_CONCURRENT_LLM is 4               |
        | memory  | "16g"   | memory and memory-swap are "16g"             |

    Scenario: The code is mounted read-only with secrets hidden
      When the run arguments are built
      Then the main checkout is mounted read-only at "/app"
      And "/app/config" is a tmpfs
      And "/app/.env" is masked by /dev/null when the checkout has a .env

    Scenario: The code comes from the main checkout, not a worktree
      Given instance.py runs from a linked worktree
      Then the mounted code is the parent of the git common directory

    Scenario: The host ssh and frshty folders never enter a container
      When the run arguments are built
      Then "~/.frshty-containers/alpha/ssh" is mounted at "~/.ssh"
      And the host "~/.ssh" and "~/.frshty" are not mounted

    Scenario: A missing mount source is refused
      Given the [container] mounts list a path that does not exist
      When the run arguments are built
      Then the command exits with "alpha: mount source <path> does not exist"

    Scenario: A missing device is refused
      Given the [container] devices list "/dev/none"
      When the run arguments are built
      Then the command exits with "alpha: device /dev/none does not exist"

    Scenario: The Docker socket is passed through with its group
      Given "/var/run/docker.sock" exists
      When the run arguments are built
      Then the socket is mounted and its group id is added

    Scenario: The GitHub token is written to a private env file
      Given the config sets job.platform "github" and github.account "bot-account"
      When the run arguments are built
      Then "~/.frshty-containers/alpha/env" has mode 0600 and holds GH_TOKEN
      And the token came from "gh auth token --user bot-account"

    Scenario: A missing gh token stops up
      Given gh has no token for the account
      When the run arguments are built
      Then the command exits with a message that starts "gh has no token for account"

  Rule: The config is copied to a stable path once

    Scenario: up copies the config to the stable path
      Given "~/.frshty-containers/alpha/config/alpha.toml" does not exist
      When "scripts/instance.py up alpha.toml" runs
      Then the stable config is a copy with mode 0600

    Scenario: An edited stable config is never overwritten
      Given the stable config differs from the given file
      When "scripts/instance.py up alpha.toml" runs
      Then the command exits with "pass <stable path> or remove it first"

  Rule: On macOS the database lives on a Docker volume

    Scenario: up moves the state database into the volume once
      Given the host is macOS
      And "state/frshty.db" exists
      When "scripts/instance.py up alpha.toml" runs
      Then the volume "frshty-alpha-db" holds the database after a quick_check of "ok"
      And the original is renamed to "frshty.db.pre-volume"
      And FRSHTY_DB is "/var/lib/frshty/frshty.db"

    Scenario: up refuses when the volume already holds a database
      Given the host is macOS and the volume already holds frshty.db
      When "scripts/instance.py up alpha.toml" runs
      Then the command exits with a copy failure

    Scenario: A Linux host keeps the database in state
      Given the host is Linux
      Then FRSHTY_DB is "~/.frshty-containers/alpha/state/frshty.db"

  Rule: check proves key and git access and exits

    Scenario: check runs the proof only
      When "scripts/instance.py check alpha.toml" runs
      Then a container "frshty-alpha-check" runs with "--rm" and "--check"
      And it exits after the proof without starting frshty.py

  Rule: down and ensure honor a down marker

    Scenario: down writes the marker and removes the container
      When "scripts/instance.py down alpha.toml" runs
      Then "~/.frshty-containers/alpha/down" holds the UTC time
      And the container "frshty-alpha" is removed

    Scenario: up removes the marker
      Given "~/.frshty-containers/alpha/down" exists
      When "scripts/instance.py up alpha.toml" runs
      Then the marker is gone

    Scenario Outline: ensure recreates only a missing container without a marker
      Given the stable config of "alpha" exists
      And the container "frshty-alpha" <state>
      And the down marker <marker>
      When "scripts/instance.py ensure" runs
      Then up <runs> for "alpha"

      Examples:
        | state                 | marker        | runs     |
        | does not exist        | is absent     | runs     |
        | does not exist        | is present    | does not run |
        | exists and runs       | is absent     | does not run |
        | exists and has exited | is absent     | does not run |

    Scenario: A recreation prints one line and writes one feed event
      Given the container "frshty-alpha" does not exist and no marker is present
      When "scripts/instance.py ensure" runs and up succeeds
      Then it prints "ensure: Container frshty-alpha did not exist; ensure recreated it from <config path>"
      And it inserts one "container_recreated" row into log_events of the instance database

    Scenario: ensure fails when an up fails
      Given up fails for "alpha"
      When "scripts/instance.py ensure" runs
      Then it prints the failure to stderr
      And it exits with code 1

    Scenario: up, down and ensure never interleave on one instance
      When up, down or ensure acts on "alpha"
      Then it holds an exclusive lock on "~/.frshty-containers/alpha/.lock"

    Scenario: A systemd user timer runs ensure every minute
      Given the units in scripts/systemd are installed
      Then "frshty-ensure.timer" runs "scripts/instance.py ensure" every minute

  Rule: reload restarts frshty.py in every instance container on new code

    Scenario: reload sends SIGHUP through docker exec
      Given instance containers "frshty-alpha" and "frshty-beta" run
      When "scripts/instance.py reload" runs
      Then each container gets "docker exec <name> kill -HUP 1"
      And "docker kill" is never used

    Scenario: reload waits for a new frshty.py process
      When "scripts/instance.py reload" runs
      Then for each container it waits up to 720 seconds for a frshty.py pid that differs from the old one
      And it prints "reload: <name> frshty.py <old> -> <new>"

    Scenario: reload fails when a container keeps its old process
      Given container "frshty-beta" keeps its old frshty.py pid past the deadline
      When "scripts/instance.py reload" runs
      Then it prints "reload: frshty-beta did not restart"
      And it exits with code 1

    Scenario: reload with no instance container fails
      Given no instance container runs
      When "scripts/instance.py reload" runs
      Then it prints "reload: no instance container is running" and exits with code 1

    Scenario Outline: reload restarts the gateway only when it exists
      Given the gateway container <gateway>
      When "scripts/instance.py reload" runs
      Then the gateway is <result>

      Examples:
        | gateway                          | result                         |
        | "gateway" exists                 | restarted                      |
        | does not exist                   | left alone                     |
        | exists only as "frshty-gateway"  | renamed to "gateway" and restarted |

  Rule: The container entrypoint proves access and supervises frshty.py

    Scenario: Seed files become private writable copies
      Given "/run/frshty/seed" holds ".claude.json" and ".gitconfig"
      When the container boots
      Then each file is copied into the home directory with mode 0600

    Scenario: The first boot generates an ed25519 key
      Given "~/.ssh" holds no key
      When the container boots
      Then "id_ed25519" is generated with comment "frshty-alpha"
      And the ssh config routes github.com and bitbucket.org to that key

    Scenario: A restart reuses the key and adds nothing
      Given the key exists on disk and on the account
      When the container boots
      Then the registration is "existing"

    Scenario: Half a key pair is refused
      Given "~/.ssh" holds only "id_ed25519.pub"
      When the container boots
      Then it prints an error that says it "holds only one half of id_ed25519"
      And the container exits with code 1 before frshty.py starts

    Scenario Outline: The key is added to the account the instance works as
      Given job.platform is "<platform>"
      When the container boots with a new key
      Then the key is added through <api> with <field> "frshty-alpha"
      And the registration is "created"

      Examples:
        | platform  | api                                              | field |
        | github    | POST /user/keys                                  | title |
        | bitbucket | POST /users/<user_account_id>/ssh-keys           | label |

    Scenario: A host label is added to the key title
      Given FRSHTY_HOST_LABEL is "desk"
      Then the key title is "frshty-alpha-desk"

    Scenario Outline: A key bootstrap failure is fatal
      Given <problem>
      When the container boots
      Then it prints an error that names <message>
      And the container exits with code 1

      Examples:
        | problem                                               | message                                                       |
        | GH_TOKEN is not set on a github instance              | GH_TOKEN is not set                                           |
        | GH_TOKEN belongs to another login than github.account | GH_TOKEN belongs to                                           |
        | GitHub answers 404 on /user/keys                      | the admin:public_key scope and the gh auth refresh command   |
        | [bitbucket] lacks user, token or user_account_id      | [bitbucket] needs user, token and user_account_id             |
        | job.platform is "gitlab"                              | unknown platform 'gitlab'                                     |
        | a configured repo path has no .git                    | is not a git repository; is the workspace mounted?            |
        | git ls-remote origin fails in a repo                  | git ls-remote origin failed                                   |
        | repos are configured but none has an origin           | no configured repository has an origin remote to verify      |

    Scenario: An instance with no repository verifies nothing
      Given the config names no repository
      When the container boots
      Then the git check passes with an empty list

    Scenario: SIGHUP drains the child and starts it again
      Given the entrypoint supervises frshty.py
      When the container receives SIGHUP
      Then the child receives SIGUSR1
      And a new child starts after the old one exits
      And the entrypoint prints {"restart": "SIGHUP", "exit": <code>}

    Scenario: A child that outlives the drain gets SIGTERM and then SIGKILL
      Given the child still runs 660 seconds after SIGHUP
      Then the child receives SIGTERM
      And it receives SIGKILL when it still runs 30 seconds later

    Scenario: SIGTERM ends the container
      When the container receives SIGTERM or SIGINT
      Then the child is terminated
      And the entrypoint exits with the child exit code and does not restart it

  Rule: deploy_local.sh merges main and deploys it, and fails when either step fails

    Scenario Outline: Deploy refuses an unsafe checkout
      Given the shared checkout <state>
      When "scripts/deploy_local.sh" runs
      Then it prints "<message>" and exits with code 1

      Examples:
        | state                                                   | message                                                                        |
        | is not on branch main                                   | deploy: <checkout> is not on main                                              |
        | holds unmerged files                                    | deploy: <checkout> holds unmerged files                                        |
        | does not merge cleanly with origin/main                 | deploy: origin/main does not merge cleanly into <checkout>; resolve it in a throwaway worktree |
        | holds ignored or untracked files that origin/main would overwrite | deploy: origin/main would overwrite untracked files in <checkout>:    |

    Scenario: Deploy merges origin/main and updates the containers
      Given the shared checkout is on main and clean
      When "scripts/deploy_local.sh" runs
      Then it fetches origin main and merges it with "git merge --no-edit" when main is not already contained
      And it verifies origin/main is an ancestor of HEAD
      And it runs "scripts/instance.py deploy"
      And it records the commit in "frshty-deployed" of the git common directory
      And it prints "deploy: <checkout> at <short sha>, instance containers deployed"

    Scenario: FRSHTY_CHECKOUT selects the checkout
      Given FRSHTY_CHECKOUT is set
      When "scripts/deploy_local.sh" runs
      Then it acts on that checkout instead of the parent of the git common directory

    Scenario: Deploy installs the pre-push name guard when the term list exists
      Given "config/name_guard_terms.tsv" exists in the checkout
      When "scripts/deploy_local.sh" runs
      Then core.hooksPath of the checkout is "<checkout>/scripts/git-hooks"

    Scenario: Deploy warns when the term list is missing
      Given "config/name_guard_terms.tsv" is missing
      When "scripts/deploy_local.sh" runs
      Then it prints "the pre-push name guard is not installed" to stderr

    Scenario: A failed deploy fails the script
      Given "scripts/instance.py deploy" exits with code 1
      When "scripts/deploy_local.sh" runs
      Then the script exits with a non-zero code
      And it does not record the commit

  Rule: instance.py deploy brings every running instance container to HEAD

    Scenario: A sidecar is not an instance container
      Given a container "alpha-browser" carries the label "frshty.instance=alpha"
      When "scripts/instance.py deploy" runs
      Then "alpha-browser" is left alone

    Scenario: A code change reloads a container that mounts the checkout
      Given "frshty-alpha" mounts the checkout at "/app"
      When "scripts/instance.py deploy" runs after a commit that changes only code
      Then the image is not rebuilt
      And "frshty-alpha" is reloaded

    Scenario: A code change is copied into a container that runs the code of its image
      Given nothing is mounted at "/app" of "frshty-alpha"
      When "scripts/instance.py deploy" runs after a commit that changes only code
      Then the image is rebuilt from HEAD
      And the files of HEAD replace "/app" except "/app/config"
      And "frshty-alpha" is reloaded, so its agent sessions live on

    Scenario: A Dockerfile change replaces the containers
      Given HEAD changes the Dockerfile, scripts/container_boot.py or core/drain.py
      When "scripts/instance.py deploy" runs
      Then the image is rebuilt
      And each instance container is made again from it

    Scenario: A replacement that does not start is undone
      Given the new container of "frshty-alpha" does not start frshty.py within 180 seconds, or frshty.py does not live for 20 seconds
      When "scripts/instance.py deploy" replaces "frshty-alpha"
      Then the old container starts again under its name
      And the command exits with code 1

    Scenario: An instance container cannot replace itself
      Given "scripts/instance.py deploy" runs inside "frshty-alpha"
      When "frshty-alpha" needs a new container
      Then the command leaves it alone and exits with code 1

  Rule: auto_deploy.sh keeps a host on origin/main

    Scenario: A new commit on main is deployed
      Given origin/main differs from the commit in "frshty-deployed"
      When "scripts/auto_deploy.sh" runs
      Then it runs "scripts/deploy_local.sh"

    Scenario: A deployed commit is left alone
      Given origin/main is the commit in "frshty-deployed"
      When "scripts/auto_deploy.sh" runs
      Then it deploys nothing and exits with code 0

    Scenario: A commit that fails is tried again
      Given "scripts/deploy_local.sh" fails for a commit
      When "scripts/auto_deploy.sh --loop" runs
      Then it tries that commit again after 600, 2400 and 5400 seconds, and then at least every 6 hours
      And it tries at once when origin/main moves
