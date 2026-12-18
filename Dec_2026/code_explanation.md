# Line-by-Line Code Explanation — IICS Header-Validated List & Reject Commands

This document breaks down both one-liner commands from [readme.md](./readme.md) into readable, multi-line blocks and explains every line and escaping detail.

---

## Why the One-Liner Looks Like This

Your IICS Command Task invokes `$PMRootDir/invoke_os_command.sh`, which runs:

```sh
eval $1
```

Because the entire command is passed as a single `Input Arguments` string:
1. **Outer wrapper uses single quotes `'...'`** — prevents the calling shell from expanding `$SRC_DIR`, `$F`, etc. before `invoke_os_command.sh` receives `$1`.
2. **Zero single quotes inside `'...'`** — POSIX shells cannot nest `'...'` inside `'...'` without fragile `'\''` breaks. Therefore, the `awk` program inside is wrapped in **double quotes `"..."`**.
3. **Escaping inside double-quoted `awk`:**
   - `\$` → passes a literal `$` to `awk` (otherwise shell tries to expand `$0`, `$$`, `$` regex anchor).
   - `\"` → passes a literal `"` to `awk` (to delimit strings inside `awk`).
   - `\\\"` → passes `\"` to `awk` (an escaped literal quote character `"` inside an `awk` string, used to detect CSV double quotes).

---

## Part 1: Command 1 — Valid & Reject `.lst` Generation

### Readable Multi-Line Version (Logical Equivalent)

```sh
# --- 1. Shell Setup & File Discovery ---
 1  PARAM_FILE="/u02/infa_shared/ParamFiles/INF_FIN/INF_FIN.prm"
 2  SECTION="[INF_FIN].[mt_adyen_blackline_settlement_details]"
 3  SRC_DIR="/u02/infa_shared/SrcFiles/BL_CCProcessor/Adyen"
 4  VALID_LST="$SRC_DIR/Adyen_Settlement_Details_Src_Files.lst"
 5  REJECT_LST="$SRC_DIR/Adyen_Settlement_Details_Reject_Files.lst"
 6
 7  for F in "$SRC_DIR"/*settlement_detail_report*.csv; do
 8      [ -f "$F" ] && printf "%s\n" "$F"
 9  done | LC_ALL=C awk \
10      -v pf="$PARAM_FILE" \
11      -v sec="$SECTION" \
12      -v vl="$VALID_LST" \
13      -v rl="$REJECT_LST" '
14
15  # --- 2. CSV Line Parser Function ---
16  function csv(s, a,   n, i, l, c, q, f) {
17      n = 0; q = 0; f = ""; l = length(s)
18      for (i = 1; i <= l; i++) {
19          c = substr(s, i, 1)
20          if (q) {
21              if (c == "\"") {
22                  if (i < l && substr(s, i + 1, 1) == "\"") {
23                      f = f "\""
24                      i++
25                  } else {
26                      q = 0
27                  }
28              } else {
29                  f = f c
30              }
31          } else {
32              if (c == "\"" && f == "") {
33                  q = 1
34              } else if (c == ",") {
35                  a[++n] = f
36                  f = ""
37              } else {
38                  f = f c
39              }
40          }
41      }
42      a[++n] = f
43      return n
44  }
45
46  # --- 3. BEGIN Block: Read $$header from Parameter File ---
47  BEGIN {
48      bom = sprintf("%c%c%c", 239, 187, 191)
49      cr  = sprintf("%c", 13)
50      in_sec  = 0
51      exp_hdr = ""
52      while ((rc = (getline l < pf)) > 0) {
53          if (substr(l, 1, 3) == bom) l = substr(l, 4)
54          sub(cr "$", "", l)
55          if (substr(l, 1, 1) == "[") {
56              sub(/[[:space:]]+$/, "", l)
57              in_sec = (l == sec)
58              continue
59          }
60          if (in_sec && index(l, "$$header=") == 1) {
61              exp_hdr = substr(l, 10)
62              break
63          }
64      }
65      close(pf)
66      if (rc < 0) {
67          print "ERROR: Cannot read param file: " pf > "/dev/stderr"
68          exit 1
69      }
70      if (exp_hdr == "") {
71          print "ERROR: $$header not found in " sec > "/dev/stderr"
72          exit 1
73      }
74      ne = csv(exp_hdr, ec)
75      printf "" > vl
76      printf "" > rl
77  }
78
79  # --- 4. Main Block: Validate Each Source CSV File ---
80  {
81      f = $0
82      bn = f
83      sub(/^.*\//, "", bn)
84      if ((getline h < f) <= 0) {
85          close(f)
86          print bn > rl
87          next
88      }
89      close(f)
90      if (substr(h, 1, 3) == bom) h = substr(h, 4)
91      sub(cr "$", "", h)
92      ns = csv(h, sc)
93      ok = (ns >= ne)
94      for (i = 1; ok && i <= ne; i++) {
95          if (sc[i] != ec[i]) ok = 0
96      }
97      if (ok) print bn > vl
98      else    print bn > rl
99  }
100 '
```

---

### Line-by-Line Breakdown of Command 1

#### Section 1: Shell Setup & File Discovery (Lines 1–13)

| Line | Code | Explanation |
| --- | --- | --- |
| **1** | `PARAM_FILE="..."` | Full path to the Informatica parameter file (`INF_FIN.prm`). |
| **2** | `SECTION="..."` | Exact section header inside `INF_FIN.prm` so `$$header=` from other sections (e.g., Barclays) is ignored. |
| **3** | `SRC_DIR="..."` | Directory containing incoming Adyen `.csv` files. |
| **4** | `VALID_LST="..."` | Output `.lst` file for files whose header matches (used by the downstream mapping). |
| **5** | `REJECT_LST="..."` | Output `.lst` file for files whose header does not match. |
| **7** | `for F in "$SRC_DIR"/*settlement_detail_report*.csv; do` | Iterates over every file matching the Adyen filename pattern. Quoting `"$SRC_DIR"` protects paths and stops `eval $1` from prematurely globbing. |
| **8** | `[ -f "$F" ] && printf "%s\n" "$F"` | Checks that `$F` is an actual regular file (if 0 files match, the glob stays literal and `[ -f ... ]` is false, safely outputting nothing). Prints one full file path per line. |
| **9** | `done \| LC_ALL=C awk` | Pipes the file list into a single `awk` process. `LC_ALL=C` forces single-byte mode across all OSes (Linux `gawk`/`mawk` & macOS BSD `awk`) so UTF-8 BOM byte checks (`239, 187, 191`) work identically everywhere. |
| **10–13** | `-v pf=... -v sec=... -v vl=... -v rl=...` | Passes shell variables safely into `awk` variables (`pf` = param file, `sec` = section, `vl` = valid list, `rl` = reject list). |

---

#### Section 2: `csv()` Parser Function (Lines 16–44)

Parses a CSV header string `s` into an array `a[1..n]`, stripping optional surrounding double quotes and properly handling commas or escaped `""` inside quoted headers.

| Line | Code | Explanation |
| --- | --- | --- |
| **16** | `function csv(s, a, n, i, l, c, q, f)` | In `awk`, extra parameters (`n, i, l, c, q, f`) act as **local variables** so they don't overwrite global variables. `s` is input string, `a` is output array. |
| **17** | `n = 0; q = 0; f = ""; l = length(s)` | Initializes column count `n`, quote-state flag `q` (`0` = outside quotes, `1` = inside quotes), current field buffer `f`, and total line length `l`. |
| **18–19** | `for (i = 1; i <= l; i++) { c = substr(s, i, 1)` | Walks through the header line one character `c` at a time. |
| **20–30** | `if (q) { ... }` | **Inside a quoted field:** |
| **21–24** | `if (c == "\"") { if (i < l && substr(s, i + 1, 1) == "\"") { f = f "\""; i++ }` | Per RFC 4180 CSV rules, two consecutive quotes `""` inside a quoted field represent one literal `"`. Appends `"` and skips the second quote (`i++`). |
| **25–27** | `else { q = 0 }` | A single `"` closes the quoted field (`q = 0`) without adding the quote to `f`. |
| **28–30** | `else { f = f c }` | Any other character inside quotes (including commas `,`) is appended literally to `f`. |
| **31–40** | `else { ... }` | **Outside a quoted field:** |
| **32–33** | `if (c == "\"" && f == "") { q = 1 }` | A `"` at the start of a field enters quote mode (`q = 1`) without adding the quote to `f`. |
| **34–36** | `else if (c == ",") { a[++n] = f; f = "" }` | A comma finishes the current column, stores it in `a[++n]`, and resets `f`. |
| **37–39** | `else { f = f c }` | Normal character is appended to the current column name `f`. |
| **42–43** | `a[++n] = f; return n` | Stores the final column after the loop ends and returns the total column count `n`. |

---

#### Section 3: `BEGIN` Block — Read & Parse `$$header` (Lines 47–77)

Runs once before reading any piped CSV filenames.

| Line | Code | Explanation |
| --- | --- | --- |
| **48** | `bom = sprintf("%c%c%c", 239, 187, 191)` | Builds the exact 3-byte UTF-8 BOM (`0xEF 0xBB 0xBF`) portably without relying on `\xef` regex support. |
| **49** | `cr = sprintf("%c", 13)` | Builds ASCII carriage return (`\r`, decimal 13) for stripping Windows CRLF line endings. |
| **50–51** | `in_sec = 0; exp_hdr = ""` | `in_sec` tracks whether we are currently inside `[INF_FIN].[mt_adyen_blackline_settlement_details]`; `exp_hdr` holds the extracted `$$header` value. |
| **52** | `while ((rc = (getline l < pf)) > 0)` | Reads `INF_FIN.prm` line by line into `l`. `rc` stores the status (`1` = line read, `0` = EOF, `-1` = file unreadable/missing). |
| **53** | `if (substr(l, 1, 3) == bom) l = substr(l, 4)` | Strips a UTF-8 BOM if present at the start of the line. |
| **54** | `sub(cr "$", "", l)` | Strips trailing `\r` if `INF_FIN.prm` was edited on Windows. |
| **55–59** | `if (substr(l, 1, 1) == "[") { sub(/[[:space:]]+$/, "", l); in_sec = (l == sec); continue }` | Whenever a `[...]` section header is seen, trims trailing spaces and sets `in_sec = 1` **only** if it exactly matches `[INF_FIN].[mt_adyen_blackline_settlement_details]`. |
| **60–63** | `if (in_sec && index(l, "$$header=") == 1) { exp_hdr = substr(l, 10); break }` | Inside the target section, matches a line starting with `$$header=` (9 characters), extracts everything from position 10 onward, and stops reading (`break`). |
| **65** | `close(pf)` | Closes the parameter file descriptor. |
| **66–69** | `if (rc < 0) { ... exit 1 }` | Fails fast with exit code `1` if `INF_FIN.prm` doesn't exist or cannot be opened. |
| **70–73** | `if (exp_hdr == "") { ... exit 1 }` | Fails fast with exit code `1` if `$$header=` is missing or blank under the target section (prevents silently accepting or rejecting every file). |
| **74** | `ne = csv(exp_hdr, ec)` | Splits `$$header` into expected columns `ec[1..ne]` (`ne = 37` for Adyen). |
| **75–76** | `printf "" > vl; printf "" > rl` | Truncates/creates both `.lst` files upfront. Guarantees stale lists from previous runs are cleared even if 0 CSV files exist today. |

---

#### Section 4: Main Block — Per-File Validation (Lines 80–99)

Runs once for every CSV file path piped from the shell `for` loop.

| Line | Code | Explanation |
| --- | --- | --- |
| **81–83** | `f = $0; bn = f; sub(/^.*\//, "", bn)` | `f` is the full path; `bn` strips everything up to the last `/` to get the filename basename (same output as `basename`). |
| **84–88** | `if ((getline h < f) <= 0) { close(f); print bn > rl; next }` | Reads **only Line 1** of file `f` into `h`. If the file is empty (0 bytes, returns `0`) or unreadable (returns `-1`), closes it, writes basename to `REJECT_LST`, and moves to the next file. |
| **89** | `close(f)` | Immediately closes `f` after reading Line 1 — never scans the rest of the file (instant even on 500 MB CSVs) and prevents hitting open file limits. |
| **90–91** | `if (substr(h, 1, 3) == bom) h = substr(h, 4); sub(cr "$", "", h)` | Strips optional UTF-8 BOM and Windows `\r` from the CSV header line. |
| **92** | `ns = csv(h, sc)` | Parses the CSV header line into columns `sc[1..ns]`, removing optional surrounding quotes. |
| **93** | `ok = (ns >= ne)` | **Prefix requirement check 1:** Source file must have at least as many columns as expected (`ns >= ne`). Extra trailing columns (`ns > ne`) are allowed; missing columns (`ns < ne`) fail immediately. |
| **94–96** | `for (i = 1; ok && i <= ne; i++) { if (sc[i] != ec[i]) ok = 0 }` | **Prefix requirement check 2:** Compares each expected column `1..ne` by exact position and exact case (`sc[i] != ec[i]`). Stops as soon as a mismatch is found. |
| **97–98** | `if (ok) print bn > vl; else print bn > rl` | Appends the basename to `VALID_LST` if valid, or `REJECT_LST` if rejected. *(In `awk`, `>` truncates only the first time a file is opened in that process — which already happened in `BEGIN` — and appends on every subsequent `print`.)* |

---

## Part 2: Command 2 — Zip & Email Rejected CSVs

### Readable Multi-Line Version (Logical Equivalent)

```sh
# --- 1. Setup & Empty-Reject Guard ---
 1  PARAM_FILE="/u02/infa_shared/ParamFiles/INF_FIN/INF_FIN.prm"
 2  SECTION="[INF_FIN].[mt_adyen_blackline_settlement_details]"
 3  SRC_DIR="/u02/infa_shared/SrcFiles/BL_CCProcessor/Adyen"
 4  REJECT_LST="$SRC_DIR/Adyen_Settlement_Details_Reject_Files.lst"
 5
 6  [ -s "$REJECT_LST" ] || {
 7      echo "No rejected files found. Skipping zip and email."
 8      exit 0
 9  }
10
11  # --- 2. Extract Email Recipients from INF_FIN.prm (Section-Scoped) ---
12  EMAILS=$(LC_ALL=C awk -v sec="$SECTION" '
13      BEGIN { bom = sprintf("%c%c%c", 239, 187, 191); cr = sprintf("%c", 13); in_sec = 0 }
14      {
15          if (substr($0, 1, 3) == bom) $0 = substr($0, 4)
16          sub(cr "$", "")
17          if (substr($0, 1, 1) == "[") { sub(/[[:space:]]+$/, ""); in_sec = ($0 == sec); next }
18          if (in_sec && index($0, "$$reject_email_to=") == 1) { print substr($0, 19); exit }
19      }
20  ' "$PARAM_FILE" | tr -d '" ')
21
22  EMAILS_CC=$(LC_ALL=C awk ... '$$reject_email_cc=' -> substr($0, 19) ... | tr -d '" ')
23  EMAILS_BCC=$(LC_ALL=C awk ... '$$reject_email_bcc=' -> substr($0, 20) ... | tr -d '" ')
24
25  if [ -z "$EMAILS" ]; then
26      echo "ERROR: $$reject_email_to not configured in $SECTION" >&2
27      exit 1
28  fi
29
30  # --- 3. Zip ONLY the Rejected CSV Files ---
31  ZIP_FILE="$SRC_DIR/Adyen_Settlement_Details_Rejected_$(date +%Y%m%d_%H%M%S).zip"
32  rm -f "$ZIP_FILE"
33  FILE_LIST=""
34  while IFS= read -r FN || [ -n "$FN" ]; do
35      [ -n "$FN" ] && [ -f "$SRC_DIR/$FN" ] || continue
36      zip -q -j "$ZIP_FILE" "$SRC_DIR/$FN"
37      FILE_LIST="${FILE_LIST}${FN}\n"
38  done < "$REJECT_LST"
39
40  # --- 4. Send Email Attachment & Clean Up Temp Zip ---
41  [ -s "$ZIP_FILE" ] && \
42      printf "The following Adyen settlement detail file(s) failed header validation and are attached:\n\n%b" "$FILE_LIST" | \
43      mailx -s "Adyen Settlement Details - Rejected Files ($(date +%Y-%m-%d))" \
44            -a "$ZIP_FILE" \
45            ${EMAILS_CC:+-c "$EMAILS_CC"} \
46            ${EMAILS_BCC:+-b "$EMAILS_BCC"} \
47            $EMAILS && \
48      rm -f "$ZIP_FILE"
```

---

### Line-by-Line Breakdown of Command 2

| Line | Code | Explanation |
| --- | --- | --- |
| **1–4** | `PARAM_FILE=...`, `SECTION=...`, `SRC_DIR=...`, `REJECT_LST=...` | Same path variables as Command 1. |
| **6–9** | `[ -s "$REJECT_LST" ] \|\| { echo "..."; exit 0; }` | `-s` tests that `$REJECT_LST` **exists and has size > 0 bytes**. If there are no rejected files, logs a message and exits `0` cleanly without creating a zip or sending an email. |
| **12–20** | `EMAILS=$(LC_ALL=C awk ... \| tr -d '" ')` | Uses the same BOM/CR-safe section parser to read `$$reject_email_to=` strictly under `[INF_FIN].[mt_adyen_blackline_settlement_details]`. `$$reject_email_to=` is 18 characters long, so `substr($0, 19)` returns everything after `=`. `tr -d '" '` strips optional quotes and whitespace (matching your `HUB_PIM` script). |
| **22–23** | `EMAILS_CC=...`, `EMAILS_BCC=...` | Same lookup for optional CC (`$$reject_email_cc=`, 18 chars → `substr($0, 19)`) and BCC (`$$reject_email_bcc=`, 19 chars → `substr($0, 20)`). Both may safely be empty. |
| **25–28** | `if [ -z "$EMAILS" ]; then ... exit 1; fi` | Fails with a clear error if `$$reject_email_to` was not configured in `INF_FIN.prm`. |
| **31–32** | `ZIP_FILE="..._$(date +%Y%m%d_%H%M%S).zip"; rm -f "$ZIP_FILE"` | Builds a timestamped zip filename and ensures no pre-existing file with that name exists. |
| **34** | `while IFS= read -r FN \|\| [ -n "$FN" ]; do` | Reads each rejected filename from `$REJECT_LST` line by line. `IFS=` preserves spaces in filenames; `-r` prevents backslash escaping; `\|\| [ -n "$FN" ]` handles a final line even without a trailing newline. |
| **35** | `[ -n "$FN" ] && [ -f "$SRC_DIR/$FN" ] \|\| continue` | Skips blank lines or missing files safely. |
| **36** | `zip -q -j "$ZIP_FILE" "$SRC_DIR/$FN"` | Adds the rejected CSV to `$ZIP_FILE`. `-q` = quiet; `-j` = **junk paths** (stores flat `.csv` filenames inside the zip instead of `/u02/infa_shared/...` folders). Note: `$REJECT_LST` itself is **never** added to the zip. |
| **37** | `FILE_LIST="${FILE_LIST}${FN}\n"` | Accumulates the rejected filenames for listing inside the email body. |
| **41** | `[ -s "$ZIP_FILE" ] &&` | Only sends the email if the zip archive was actually created and is non-empty. |
| **42** | `printf "...\n\n%b" "$FILE_LIST"` | Formats the email body (`%b` expands the `\n` separators in `$FILE_LIST`) and pipes it to `mailx`. |
| **43–44** | `mailx -s "..." -a "$ZIP_FILE"` | Sets the email subject (with today's date) and attaches the `.zip` file. |
| **45–46** | `${EMAILS_CC:+-c "$EMAILS_CC"} ${EMAILS_BCC:+-b "$EMAILS_BCC"}` | POSIX parameter expansion: includes `-c "$EMAILS_CC"` **only if** `EMAILS_CC` is non-empty (and similarly `-b` for `EMAILS_BCC`). Avoids passing empty flags to `mailx`. |
| **47** | `$EMAILS` | Passes the `To` recipient(s) from `$$reject_email_to`. |
| **48** | `&& rm -f "$ZIP_FILE"` | Deletes the temporary `.zip` **only if `mailx` succeeded** (`&&`), keeping `$SRC_DIR` clean while preserving the `.zip` for troubleshooting if `mailx` ever fails. |

---

## Quick Reference: Compressed vs. Readable Escaping

When converting the readable `awk` block above into the single-line `'...'` argument for `invoke_os_command.sh`:

| Readable `awk` | Inside Double-Quoted One-Liner | Why |
| --- | --- | --- |
| `"$$header="` | `\"\$\$header=\"` | `\"` passes literal `"` to `awk`; `\$\$` prevents shell from expanding `$$` to process ID (PID). |
| `sub(cr "$", "", l)` | `sub(cr\"\$\",\"\",l)` | `\$` passes regex end-of-line `$` literally to `awk`. |
| `f = $0` | `f=\$0` | `\$0` passes `awk`'s current input line `$0` instead of shell's script name `$0`. |
| `c == "\""` | `c==\"\\\"\"` | Outer `\"` opens/closes the `awk` string; inner `\\\"` passes `\"` so `awk` compares against a single literal double-quote character. |

