# Syntax asset provenance and licenses

The three grammar files in this directory are unmodified copies of the corresponding raw files in [`sharkdp/bat`](https://github.com/sharkdp/bat/tree/73dc3258bec83bd7c66334f05b13c2d8221859f9/assets/syntaxes/02_Extra) at immutable commit `73dc3258bec83bd7c66334f05b13c2d8221859f9`. The local filename changes below do not alter grammar contents.

SHA-256 checksums are over the vendored file bytes; the Bat Git blob IDs are included as provenance cross-checks.

| Local file | Pinned Bat source file | Bat Git blob | SHA-256 | Upstream grammar source and license scope |
| --- | --- | --- | --- | --- |
| `TypeScript.sublime-syntax` | [`TypeScript.sublime-syntax`](https://raw.githubusercontent.com/sharkdp/bat/73dc3258bec83bd7c66334f05b13c2d8221859f9/assets/syntaxes/02_Extra/TypeScript.sublime-syntax) | `68c9b4a942f2e11b2b50b8240a4e9d44d2431bfb` | `28ee3a665973468be16e44c89fdae5cf1f865680132c086b6973c2b3900dfb5e` | Microsoft [`TypeScript.tmLanguage`](https://raw.githubusercontent.com/microsoft/TypeScript-Sublime-Plugin/ba45efd058df5111837e30fb9598cfc8cbd51095/TypeScript.tmLanguage), from [`TypeScript-Sublime-Plugin`](https://github.com/microsoft/TypeScript-Sublime-Plugin/tree/ba45efd058df5111837e30fb9598cfc8cbd51095); Apache-2.0. |
| `TypeScriptReact.sublime-syntax` | [`TypsecriptReact.sublime-syntax`](https://raw.githubusercontent.com/sharkdp/bat/73dc3258bec83bd7c66334f05b13c2d8221859f9/assets/syntaxes/02_Extra/TypsecriptReact.sublime-syntax) (renamed to correct the filename typo) | `1b57bb140dd5423d89d884b2f1a3c2e489a54b64` | `3eb1604174189b235d0dc116bc919118205a0b9ad084bdfbea1148eee1f85e4b` | Microsoft [`TypeScriptReact.tmLanguage`](https://raw.githubusercontent.com/microsoft/TypeScript-Sublime-Plugin/ba45efd058df5111837e30fb9598cfc8cbd51095/TypeScriptReact.tmLanguage), from the same pinned [`TypeScript-Sublime-Plugin`](https://github.com/microsoft/TypeScript-Sublime-Plugin/tree/ba45efd058df5111837e30fb9598cfc8cbd51095) commit; Apache-2.0. |
| `JavaScriptBabel.sublime-syntax` | [`JavaScript (Babel).sublime-syntax`](https://raw.githubusercontent.com/sharkdp/bat/73dc3258bec83bd7c66334f05b13c2d8221859f9/assets/syntaxes/02_Extra/JavaScript%20%28Babel%29.sublime-syntax) (renamed) | `2f08e47f7647d48f92be9dcae164764a5529421f` | `8072942a98bf6d87331f3bc9245919a2642e91d332e2c331e6964e7ca9675434` | [`babel/babel-sublime`](https://github.com/babel/babel-sublime/tree/f4579f9107996c16208466248a85dc2296083a5f), pinned at `f4579f9107996c16208466248a85dc2296083a5f`; its `JavaScript (Babel).YAML-tmLanguage` and `JavaScript (Babel).tmLanguage` source forms are present at that commit; MIT. |

## License texts and scope

- [`LICENSE-APACHE-2.0.txt`](LICENSE-APACHE-2.0.txt) is the verbatim `LICENSE` from the pinned Microsoft TypeScript-Sublime-Plugin commit. It applies to both TypeScript grammar assets above.
- [`LICENSE-MIT.txt`](LICENSE-MIT.txt) is the verbatim `LICENSE` from the pinned Babel-Sublime commit. It applies to `JavaScriptBabel.sublime-syntax`.
- [`NOTICE-BAT.txt`](NOTICE-BAT.txt) is the verbatim root `NOTICE` from pinned Bat commit `73dc3258bec83bd7c66334f05b13c2d8221859f9`. Bat's corresponding `LICENSE-APACHE` and `LICENSE-MIT` files are included verbatim as [`LICENSE-BAT-APACHE-2.0.txt`](LICENSE-BAT-APACHE-2.0.txt) and [`LICENSE-BAT-MIT.txt`](LICENSE-BAT-MIT.txt) for any Bat-authored conversion or packaging contribution.
- These notices are asset-specific, not a license declaration for the surrounding project or other files. Bat's package metadata declares `MIT OR Apache-2.0` for bat itself; its syntax tree pins the TypeScript and Babel source repositories at the exact commits above. The Bat texts do not replace or broaden the upstream grammar licenses.

## Conversion and coverage notes

Bat's [`doc/assets.md`](https://github.com/sharkdp/bat/blob/73dc3258bec83bd7c66334f05b13c2d8221859f9/doc/assets.md) documents converting `.tmLanguage` definitions to `.sublime-syntax` with Sublime Text and converting YAML TextMate definitions with PackageDev as needed.

Bat's Babel source repository contains both YAML and plist/TextMate forms, so this notice identifies the pinned upstream project and available grammar sources without asserting which equivalent source form was used for that conversion.

This directory vendors Bat's final `.sublime-syntax` assets verbatim; no local grammar conversion or content edits were made.

The Babel grammar contains an upstream GraphQL context, but these assets do **not** make or imply a GraphQL fenced-language coverage claim.