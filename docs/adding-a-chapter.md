# Adding a chapter

Each chapter is one file in `public/js/chapters/` with a default export, listed in `chapters/index.js`. `log.js` is the shortest complete example.

- `id`, `title`, `blurb`, `lead`: plain text (`lead` may hold inline HTML). `id` is also the page's hash.
- `intro`, `body`: HTML shown before and after the simulation.
- `lab`: the simulation. The shape is described above `mountLab` in `core.js`.
- `java`: `[{ text, snippet }]`. `snippet` is the name of a `snippet:start` region in `examples/java`. Run `npm run snippets` after changing a Java file.
- `settings`: `[[name, default, text]]`
- `edges`: `[[question, answerHtml]]`
- `quiz`: at least three `{ q, options, answer, why, hint }`, where `answer` is an index.
- `custom(root)`: optional extra mounted after `body`. It may return a clean-up function.

Rules of Kafka that can be written as a pure function belong in `public/js/kafka.js`, with a test in `tests/`.
