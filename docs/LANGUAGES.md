# Page language

The page supports English, Traditional Chinese, and Japanese, switchable in the bottom left corner. The selection is saved in the browser for each individual user, defaulting to English.

| Content | Language |
| --- | --- |
| Page text, buttons, prompts | Matches selected language |
| Error messages and check results displayed on the page | Matches selected language; unrecognized messages (e.g., database errors) remain in original text |
| Command output, log, API responses | English |
| User-defined names, descriptions, and data | Not translated |

## Files

| File | Content |
| --- | --- |
| `dev/web/lang.js` | Language list, `tx`, `message`, and switching |
| `dev/web/lang/zh.json`, `ja.json` | Translations. `words` is for page text, `messages` is for program messages. Left side is original English, right side is translation |
| `dev/crates/ui/src/languages.rs` | Automatic check |

Code is written in English only. English itself is the key for finding translations, so if English changes, translations must be updated accordingly.

## Add a line of text

- **page**: Write ``tx`Open ${name}` `` in js, and add `"Open {0}": "打開 {0}"` to the `words` of two language files. Write English directly in HTML files.
- **Program messages**: Write in English in Rust as usual, e.g., `bail!("there is no column '{name}'")`, and add `"there is no column '{0}'": "沒有欄位「{0}」"` to `messages`. After the page receives the message, identify which sentence it is based on the English version, then switch to the translation.
- `{0}`, `{1}` are numbered by order of appearance; translation order can be swapped, but none can be omitted.
- A sentence must be written as a whole, not composed of several segments, because the order in other languages differs.

## Automatic Check

Run in `dev/`:

```bash
cargo test -p ui languages
```

The following cases will fail, listing the file, line number, and text:

- Missing Chinese or Japanese translation, or the translated `{0}` and HTML tags differ from the English version;
- Language files contain sentences that are no longer in use;
- Page text is not written within `tx`, or Chinese is written directly;
- Rust program text is not in English.

Detection is based on text appearance and does not guarantee catching everything: if a single English word (e.g., `"Saved"`) is not within HTML, it will not be treated as page text. Non-translatable strings like product names and codes are listed in `NAMES` within `languages.rs`.

## Add a Language

1. Copy `zh.json`, and translate the right side.
2. Add a line to `LANGUAGES` in `lang.js`.
3. Add new files in `crates/ui/src/assets.rs` and `server.rs`.
4. Add language codes to `every_text_is_translated` in `languages.rs`.

Some initial Chinese and Japanese drafts of messages were translated by local models, then terminology was unified and spot-checked; they were not proofread sentence by sentence. If you see an unnatural sentence, you can correct it directly in the language file.
