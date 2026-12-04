# Vendored front-end assets

Every file here is served from our own origin; nothing is loaded from a CDN or another origin (ADR 0029). The
SHA-256 of each file is in `CHECKSUMS` and checked by `make check`. Downloaded on 2026-12-04 with the owner's
approval (part 2.0a3).

| Directory | Project, version | Licence | Source (official release) | SHA-256 of the release archive |
|---|---|---|---|---|
| `uplot/` | uPlot 1.6.32 (`dist/uPlot.iife.min.js`, `dist/uPlot.min.css`) | MIT (`uplot/LICENSE`) | npm `uplot@1.6.32` | — (npm tarball, files checked in `CHECKSUMS`) |
| `fonts/` | Inter 4.1 (`web/Inter-Regular.woff2`, `web/Inter-SemiBold.woff2`) | SIL OFL 1.1 (`fonts/LICENSE-Inter.txt`) | github.com/rsms/inter release v4.1, `Inter-4.1.zip` | `9883fdd4a49d4fb66bd8177ba6625ef9a64aa45899767dde3d36aa425756b11e` |
| `fonts/` | JetBrains Mono 2.304 (`fonts/webfonts/JetBrainsMono-Regular.woff2`) | SIL OFL 1.1 (`fonts/LICENSE-JetBrainsMono.txt`) | github.com/JetBrains/JetBrainsMono release v2.304, `JetBrainsMono-2.304.zip` | `6f6376c6ed2960ea8a963cd7387ec9d76e3f629125bc33d1fdcd7eb7012f7bbf` |
| `lucide/` | Lucide 1.87.0: `sprite.svg` built from 41 of its SVG icons (paths unchanged, wrapped as `<symbol>`) | ISC (`lucide/LICENSE`) | github.com/lucide-icons/lucide release 1.87.0, `lucide-icons-1.87.0.zip` | `e2e6ee4a41970d0a1e834096c702866a029e5b7ee2facb79ed10bc42e480c2e4` |

**Fonts are subsets (part 2.0b1, owner approval 5 Dec 2026).** The official files (111 KB + 115 KB Inter, 92 KB JetBrains
Mono = 318 KB) were cut to Latin, Latin-1, Latin Extended-A, general punctuation, arrows and a few symbols by
`scripts/subset_fonts.sh` (fonttools 4.69.1 with brotli 1.2.1, in a dev-only venv; layout features kept, hinting
removed): 32.8 KB + 33.7 KB + 25.6 KB = **92.1 KB**, under the 250 KB budget. To rebuild, unpack the two release
archives above and run the script on their `Inter-Regular.woff2`, `Inter-SemiBold.woff2` and
`JetBrainsMono-Regular.woff2`. Urdu will need its own Arabic-script font.
