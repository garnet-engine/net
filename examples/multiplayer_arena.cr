require "./multiplayer_arena/arena"

# Headless arena demo: 1 server and 2 predicted clients as in-process peers
# over a lossy simulated network. Run with
# `crystal run examples/multiplayer_arena.cr`.
result = MultiplayerArena.run
result.session.close
exit(result.converged ? 0 : 1)
