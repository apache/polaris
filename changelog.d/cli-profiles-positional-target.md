### Fixes

- The Python CLI's `profiles` subcommands now act on the profile named by the positional argument
  rather than the one given to the global `--profile` option. `polaris profiles delete prod
  --profile dev` deleted `dev` and exited 0, and `profiles get` printed another profile's stored
  settings, because the target depended on which of the two was written last.
