# Read scenarios without --random-objects

Each `*.js` file is a read scenario as `GenerateReadScenario` rendered it at commit
`c0297aaac` (release v5.17.1), the commit before `--random-objects` was added. The
cases are in `readGoldenCases` in `../../generator_read_golden_test.go`.

`TestReadScenarioFlagOffMatchesGolden` checks that a read without `--random-objects`
still renders these bytes. To regenerate, in a temporary worktree at `c0297aaac` with
that test file copied in, run from `cli/`:

```sh
SPT_UPDATE_GOLDEN=1 go test ./internal/scenario -run TestReadScenarioFlagOffMatchesGolden -count=1
```

and copy its `testdata/read_flag_off/*.js` here. The files are marked `-text` in
`.gitattributes`, so no checkout changes their bytes.
