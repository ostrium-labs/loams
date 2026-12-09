# Examples for the Loams SDKs

Loams SDK **0.1.2** was released on October 26, 2026, and the `v0.1.2` source tag
is available. The TypeScript and Python SDKs are the two this repository ships;
each has a separate example repository.

| SDK | App example in this repository | Separate example repository | Install at 0.1.2 |
| --- | --- | --- | --- |
| TypeScript | [notes](typescript/examples/notes/main.ts) | [loams-typescript](https://github.com/ostrium-labs/loams-typescript) | `@loams/client@0.1.2` |
| Python | [notes](python/examples/notes/main.py) | [loams-python](https://github.com/ostrium-labs/loams-python) | `loams==0.1.2` |

## Run source examples from the matching release

```sh
git clone --branch v0.1.2 --depth 1 https://github.com/ostrium-labs/loams.git
```

Follow each language's README for its toolchain and build commands. The app
examples use `LOAMS_ENDPOINT=http://127.0.0.1:8080` and a namespace supplied through
`LOAMS_NAMESPACE`. `LOAMS_API_KEY` is optional for a local engine with auth off.
Use a dedicated namespace for examples because they create and update data.

## Where changes belong

Edit the standalone example repositories (`ostrium-labs/loams-typescript` and
`ostrium-labs/loams-python`) for the examples; the SDKs themselves are in
`sdks/typescript` and `sdks/python` here.
