# Google Photos Takeout Sidecar & Multi-ZIP Matching Specification

When exporting a library through Google Takeout, archives larger than the chosen split size (up to **50 GB** per file; archive links remain valid for **about 7 days** and allow **5 downloads**) are divided across numbered `.zip` parts (`takeout-...-001.zip`, `takeout-...-002.zip`, ...). Capture timestamps (`photoTakenTime`) and original filenames (`title`) are written into separate `.json` sidecar files rather than embedded back into modified EXIF headers.

Because Google shortens long sidecar filenames and shifts duplicate counters `(1)`, naive `<filename>.json` lookups fail on real exports. This specification documents the seven pairing rules and streaming decompression bounds used by the browser-based [Google Photos Takeout Helper](https://storagebites.com/google-photos-takeout-helper).

---

## 1. Cross-Part Directory Indexing

A photo or video and its JSON sidecar always share the exact same archive directory (for example `Takeout/Google Photos/Photos from 2022/`), but Google frequently places `IMG_4821.HEIC` in part `001.zip` and `IMG_4821.HEIC.supplemental-metadata.json` in part `004.zip`.

Parsers must scan the ZIP64 End of Central Directory (EOCD) across **all** selected `.zip` parts before running filename resolution, then group entries strictly by normalized folder path.

---

## 2. Deterministic Filename Pairing Order

Within a single folder, sidecars are paired against media entries in exact precedence order without fuzzy guessing. Any sidecar matching zero or multiple unresolved files remains flagged as unmatched rather than misassigned.

### Rule 1: Sidecar Suffixes & Duplicate `(n)` Repositioning

Google emits two sidecar naming conventions:

- Legacy exports: `<media_name>.json`
- Current exports: `<media_name>.supplemental-metadata.json`

When two files in the same folder share a name, Google places `(n)` **before the media extension** on the image, but **before `.json`** on the sidecar:

| Media Entry in ZIP | Corresponding Sidecar Entry in ZIP |
| :--- | :--- |
| `IMG_1042.JPG` | `IMG_1042.JPG.supplemental-metadata.json` |
| `IMG_1042(1).JPG` | `IMG_1042.JPG.supplemental-metadata(1).json` *(or `IMG_1042.JPG(1).json`)* |

Rewriting `(n)` back before the media extension yields the exact target filename for direct lookup.

### Rule 2: 51-Character Filename Truncation (`CUT_LENGTH = 51`)

Google caps the total sidecar filename length (including `.json`) at **51 characters**, truncating `.supplemental-metadata` first and the base filename second:

```text
Media file (44 chars):
  20230814_193210_amalfi_coast_sunset_pano.jpg

Full theoretical sidecar (71 chars -> exceeds 51):
  20230814_193210_amalfi_coast_sunset_pano.jpg.supplemental-metadata.json

Actual Takeout sidecar in ZIP (51 chars):
  20230814_193210_amalfi_coast_sunset_pano.jpg.s.json
```

If the media filename itself exceeds 46 characters, Google drops the supplemental suffix completely and slices the stem:

```text
Media file (52 chars):
  Screenshot_2024-11-03-14-22-09-418_com.android.chrome.png

Actual Takeout sidecar in ZIP (51 chars):
  Screenshot_2024-11-03-14-22-09-418_com.android.json
```

**Resolution algorithm (`MAY_BE_CUT = 47`):**
1. Treat a sidecar as potentially truncated only if its basename is `>= 47` characters (allowing for `(n)` shifts) or carries a partial `.supplemental-metadata` prefix (`.s.json` through `.supplemental-metadat.json`).
2. Filter unclaimed media files in the same folder whose name starts with the remaining prefix and carries the same `(n)` counter.
3. If exactly **one** unclaimed media file matches, pair them.
4. If **multiple** unclaimed media files share that 46-character prefix, read the parsed JSON `title` string (`sidecar.title`) and match the candidate whose full filename equals `title`. Otherwise leave unmatched.

### Rule 3: Localized `-edited` Variants

Edited copies exported alongside the original (`IMG_1042-edited.jpg`, `-bearbeitet`, `-modifié`, `-editado`, `-modificato`, `-bewerkt`, `-edytowane`, `-編集済み`, `-已编辑`, `-편집됨`) often lack their own JSON file. When unmatched directly, they inherit the timestamp of the base file (`IMG_1042.jpg`) in the same folder.

### Rule 4: Live / Motion Photo Video Companions

On iOS Live Photos and Android Motion Photos, Takeout exports a still (`IMG_2090.HEIC`) plus a short clip (`IMG_2090.MP4`) that sometimes omits its own `.MP4.json`. An unmatched video entry inherits the sidecar of the single matched photo in the same folder sharing the identical stem.

### Rule 5: Non-Media Folder JSON Exclusion

Album-level files (`metadata.json`, `shared_album_comments.json`, `print-subscriptions.json`, `user-generated-memory-titles.json`) do not reference a media extension, have no supplemental suffix, and are shorter than 47 characters. Exclude them from unmatched-sidecar warnings.

---

## 3. Bounded Browser-Side Inflate (`1 MiB` Hard Cutoff)

Real Takeout JSON sidecars are typically `400 B` to `4 KiB`. Because ZIP local file headers can report forged uncompressed sizes (zip bombs), a browser parser running `DecompressionStream("deflate-raw")` should count output bytes as chunks arrive and abort the stream immediately past **1 MiB** (`1,048,576` bytes), reading at most `1 MiB + 64 KiB` of compressed input:

```ts
export const SIDECAR_MAX = 1024 * 1024;

export async function inflateBounded(
  chunks: AsyncIterable<Uint8Array>,
  maxBytes = SIDECAR_MAX,
): Promise<Uint8Array | null> {
  const ds = new DecompressionStream("deflate-raw");
  const writer = ds.writable.getWriter();
  const reader = ds.readable.getReader();
  const out: Uint8Array[] = [];
  let total = 0;
  let aborted = false;

  const feed = (async () => {
    for await (const chunk of chunks) {
      if (aborted) return;
      await writer.write(chunk);
    }
    await writer.close();
  })();

  while (true) {
    const { value, done } = await reader.read();
    if (done) break;
    total += value.byteLength;
    if (total > maxBytes) {
      aborted = true;
      await reader.cancel();
      return null;
    }
    out.push(value);
  }
  await feed;
  const merged = new Uint8Array(total);
  let offset = 0;
  for (const part of out) {
    merged.set(part, offset);
    offset += part.byteLength;
  }
  return merged;
}
```

Only three JSON fields are needed from each sidecar: `photoTakenTime.timestamp`, `creationTime.timestamp` (Unix seconds, rejecting `<= 0` or year `> 9999`), and `title` (capped at `1,024` chars).

---

## 4. Reference Browser Implementation

- [Google Photos Takeout Helper](https://storagebites.com/google-photos-takeout-helper): runs the full ZIP64 central-directory reader, 51-character sidecar matcher, CSV manifest exporter, and `showDirectoryPicker` local folder extractor in a zero-network browser WebWorker.
- [Local Duplicate Photo Finder](https://storagebites.com/duplicate-photo-finder): companion browser WebWorker utility for finding exact byte-identical photos across extracted folders using WebCrypto `SHA-256`.
