# IICS Adyen Settlement Details — Header-Validated List & Reject Generation

## Overview

Replaces the existing IICS Command Task list-generation command with a scriptless one-liner executed via `$PMRootDir/invoke_os_command.sh` (`eval $1`).

### Requirements Implemented
1. **Valid List File (`Adyen_Settlement_Details_Src_Files.lst`)**
   - Filters `*settlement_detail_report*.csv` files against `$$header` strictly under `[INF_FIN].[mt_adyen_blackline_settlement_details]` in `INF_FIN.prm`.
   - **Prefix match (Informatica positional flat-file safe):** First *N* columns of the source CSV must match the *N* columns in `$$header` in exact positions `1..N`. Extra trailing columns (positions `N+1..`) are allowed. Extra columns inserted in the middle, swapped columns, missing columns, or renamed columns are rejected.
   - **Formatting normalization:** Strips UTF-8 BOM (`\xEF\xBB\xBF`), Windows CRLF (`\r\n`), and optional CSV double quotes (`"..."`) on both `INF_FIN.prm` and source CSV headers. Column names are compared with **exact case sensitivity**.
   - Reads only Line 1 of each CSV file (fast even on large multi-hundred-MB files).
   - Writes basenames only (matching existing `xargs -n1 basename` behavior).
2. **Reject List File (`Adyen_Settlement_Details_Reject_Files.lst`)**
   - Lists basenames of all matching `*settlement_detail_report*.csv` files that fail header validation (including 0-byte empty files).
   - Both `.lst` files are freshly truncated on every run so stale filenames never persist.
3. **Separate Zip & Email One-Liner (for later integration)**
   - Reads `Adyen_Settlement_Details_Reject_Files.lst`; if empty, exits `0` cleanly without zipping or emailing.
   - Zips **only** the rejected `.csv` files (`zip -q -j`, flat archive, excluding `.lst` itself).
   - Reads email recipients (`$$reject_email_to`, `$$reject_email_cc`, `$$reject_email_bcc`) from `[INF_FIN].[mt_adyen_blackline_settlement_details]` in `INF_FIN.prm`.
   - Emails the `.zip` attachment via `mailx` and removes the temporary `.zip` after send.

---

## IICS Command Task Configuration

### Command 1 — Valid & Reject `.lst` Generation (Ready Now)

- **Script File Name:** `$PMRootDir/invoke_os_command.sh`
- **Input Arguments:** *(verify `PARAM_FILE` path matches your server)*

```sh
'PARAM_FILE="/u02/infa_shared/ParamFiles/INF_FIN/INF_FIN.prm"; SECTION="[INF_FIN].[mt_adyen_blackline_settlement_details]"; SRC_DIR="/u02/infa_shared/SrcFiles/BL_CCProcessor/Adyen"; VALID_LST="$SRC_DIR/Adyen_Settlement_Details_Src_Files.lst"; REJECT_LST="$SRC_DIR/Adyen_Settlement_Details_Reject_Files.lst"; for F in "$SRC_DIR"/*settlement_detail_report*.csv; do [ -f "$F" ] && printf "%s\n" "$F"; done | LC_ALL=C awk -v pf="$PARAM_FILE" -v sec="$SECTION" -v vl="$VALID_LST" -v rl="$REJECT_LST" "function csv(s,a,n,i,l,c,q,f){n=0;q=0;f=\"\";l=length(s);for(i=1;i<=l;i++){c=substr(s,i,1);if(q){if(c==\"\\\"\"){if(i<l&&substr(s,i+1,1)==\"\\\"\"){f=f\"\\\"\";i++}else q=0}else f=f c}else{if(c==\"\\\"\"&&f==\"\")q=1;else if(c==\",\"){a[++n]=f;f=\"\"}else f=f c}}a[++n]=f;return n} BEGIN{bom=sprintf(\"%c%c%c\",239,187,191);cr=sprintf(\"%c\",13);in_sec=0;exp_hdr=\"\";while((rc=(getline l < pf))>0){if(substr(l,1,3)==bom)l=substr(l,4);sub(cr\"\$\",\"\",l);if(substr(l,1,1)==\"[\"){sub(/[[:space:]]+\$/,\"\",l);in_sec=(l==sec);continue}if(in_sec&&index(l,\"\$\$header=\")==1){exp_hdr=substr(l,10);break}}close(pf);if(rc<0){print \"ERROR: Cannot read param file: \" pf > \"/dev/stderr\";exit 1}if(exp_hdr==\"\"){print \"ERROR: \$\$header not found in \" sec > \"/dev/stderr\";exit 1}ne=csv(exp_hdr,ec);printf \"\" > vl;printf \"\" > rl} {f=\$0;bn=f;sub(/^.*\//,\"\",bn);if((getline h < f)<=0){close(f);print bn > rl;next}close(f);if(substr(h,1,3)==bom)h=substr(h,4);sub(cr\"\$\",\"\",h);ns=csv(h,sc);ok=(ns>=ne);for(i=1;ok&&i<=ne;i++){if(sc[i]!=ec[i])ok=0}if(ok)print bn > vl;else print bn > rl}"'
```

> **Why single quotes `'...'` on the outside with zero single quotes inside?**
> Matches your existing `HUB_PIM` `invoke_os_command.sh` pattern: prevents premature `$VAR` expansion before `eval $1` runs and avoids fragile `'\''` escaping in IICS `Input Arguments`.

---

### Command 2 — Zip & Email Rejected CSVs (Prepared Separately for Later)

#### 1. Add email parameters to `INF_FIN.prm` under `[INF_FIN].[mt_adyen_blackline_settlement_details]`

```ini
[INF_FIN].[mt_adyen_blackline_settlement_details]
#run_date_format=mm/dd/yyyy
$$run_date=
$$header=Company Account,Merchant Account,...
$$reject_email_to=user1@company.com,user2@company.com
$$reject_email_cc=support@company.com
$$reject_email_bcc=
```

#### 2. IICS Command Task Entry (as `Script2` or a separate Command Task **before** `cmnd_rm_junk` archival)

> **Important Timing Note:** Your existing `cmnd_rm_junk` task runs `mv /u02/infa_shared/SrcFiles/BL_CCProcessor/Adyen/*.csv .../Archive/`. Run Command 2 **before** `cmnd_rm_junk` so the rejected CSVs are still in `Adyen/`. (If you ever place it *after* archival, point `SRC_DIR` to `.../Adyen/Archive` while keeping `REJECT_LST` pointing to `.../Adyen/Adyen_Settlement_Details_Reject_Files.lst`.)

- **Script File Name:** `$PMRootDir/invoke_os_command.sh`
- **Input Arguments:**

```sh
'PARAM_FILE="/u02/infa_shared/ParamFiles/INF_FIN/INF_FIN.prm"; SECTION="[INF_FIN].[mt_adyen_blackline_settlement_details]"; SRC_DIR="/u02/infa_shared/SrcFiles/BL_CCProcessor/Adyen"; REJECT_LST="$SRC_DIR/Adyen_Settlement_Details_Reject_Files.lst"; [ -s "$REJECT_LST" ] || { echo "No rejected files found. Skipping zip and email."; exit 0; }; EMAILS=$(LC_ALL=C awk -v sec="$SECTION" "BEGIN{bom=sprintf(\"%c%c%c\",239,187,191);cr=sprintf(\"%c\",13);in_sec=0} {if(substr(\$0,1,3)==bom)\$0=substr(\$0,4);sub(cr\"\$\",\"\");if(substr(\$0,1,1)==\"[\"){sub(/[[:space:]]+\$/,\"\");in_sec=(\$0==sec);next}if(in_sec&&index(\$0,\"\$\$reject_email_to=\")==1){print substr(\$0,19);exit}}" "$PARAM_FILE" | tr -d "\" "); EMAILS_CC=$(LC_ALL=C awk -v sec="$SECTION" "BEGIN{bom=sprintf(\"%c%c%c\",239,187,191);cr=sprintf(\"%c\",13);in_sec=0} {if(substr(\$0,1,3)==bom)\$0=substr(\$0,4);sub(cr\"\$\",\"\");if(substr(\$0,1,1)==\"[\"){sub(/[[:space:]]+\$/,\"\");in_sec=(\$0==sec);next}if(in_sec&&index(\$0,\"\$\$reject_email_cc=\")==1){print substr(\$0,19);exit}}" "$PARAM_FILE" | tr -d "\" "); EMAILS_BCC=$(LC_ALL=C awk -v sec="$SECTION" "BEGIN{bom=sprintf(\"%c%c%c\",239,187,191);cr=sprintf(\"%c\",13);in_sec=0} {if(substr(\$0,1,3)==bom)\$0=substr(\$0,4);sub(cr\"\$\",\"\");if(substr(\$0,1,1)==\"[\"){sub(/[[:space:]]+\$/,\"\");in_sec=(\$0==sec);next}if(in_sec&&index(\$0,\"\$\$reject_email_bcc=\")==1){print substr(\$0,20);exit}}" "$PARAM_FILE" | tr -d "\" "); if [ -z "$EMAILS" ]; then echo "ERROR: \$\$reject_email_to not configured in $SECTION" >&2; exit 1; fi; ZIP_FILE="$SRC_DIR/Adyen_Settlement_Details_Rejected_$(date +%Y%m%d_%H%M%S).zip"; rm -f "$ZIP_FILE"; FILE_LIST=""; while IFS= read -r FN || [ -n "$FN" ]; do [ -n "$FN" ] && [ -f "$SRC_DIR/$FN" ] || continue; zip -q -j "$ZIP_FILE" "$SRC_DIR/$FN"; FILE_LIST="${FILE_LIST}${FN}\n"; done < "$REJECT_LST"; [ -s "$ZIP_FILE" ] && printf "The following Adyen settlement detail file(s) failed header validation and are attached:\n\n%b" "$FILE_LIST" | mailx -s "Adyen Settlement Details - Rejected Files ($(date +%Y-%m-%d))" -a "$ZIP_FILE" ${EMAILS_CC:+-c "$EMAILS_CC"} ${EMAILS_BCC:+-b "$EMAILS_BCC"} $EMAILS && rm -f "$ZIP_FILE"'
```

---

## Local Test Workspace (`Dec_2026/`)

| File / Folder | Purpose |
| --- | --- |
| `invoke_os_command.sh` | Local simulation of `$PMRootDir/invoke_os_command.sh` (`eval $1`) |
| `ParamFiles/INF_FIN.prm` | Sample parameter file matching your screenshot (plus a conflicting `$$header=` in the Barclays section to verify section scoping, and sample `$$reject_email_*` params) |
| `SrcFiles/` | 11 sample CSV test files covering every valid/reject/ignore edge case + generated `.lst` outputs |
| `run_tests.sh` | Automated 13-assertion test suite covering both commands, `sh`/`bash`, `eval $1`/`eval "$1"`, BOM/CRLF, quotes, spaces in filenames, empty dirs, missing param file, and mocked `mailx` + zip inspection |

### Test Matrix Verified (13/13 Passing)

| Test Case | Expected | Result |
| --- | --- | --- |
| `01_exact_match_settlement_detail_report_20261218.csv` (37 exact cols) | Valid | PASS |
| `02_extra_trailing_cols_settlement_detail_report_20261218.csv` (40 cols, extra at end) | Valid | PASS |
| `03_quoted_headers_crlf_settlement_detail_report_20261218.csv` (quoted + CRLF + 1 extra) | Valid | PASS |
| `04_utf8_bom_crlf_settlement_detail_report_20261218.csv` (UTF-8 BOM + CRLF) | Valid | PASS |
| `05_extra_middle_col_settlement_detail_report_20261218.csv` (extra col at pos 4) | Reject | PASS |
| `06_swapped_cols_settlement_detail_report_20261218.csv` (`TimeZone`/`Type` swapped) | Reject | PASS |
| `07_missing_col_settlement_detail_report_20261218.csv` (36 cols) | Reject | PASS |
| `08_case_mismatch_settlement_detail_report_20261218.csv` (`company account`) | Reject | PASS |
| `09_prefix_trap_settlement_detail_report_20261218.csv` (`Card Number Extra`) | Reject | PASS |
| `10_empty_file_settlement_detail_report_20261218.csv` (0 bytes) | Reject | PASS |
| `other_unrelated_file.csv` (does not match glob) | Ignored | PASS |
| Filenames with spaces + no trailing newline | Handled | PASS |
| Empty directory (pre-seeded stale `.lst` files truncated to 0 bytes) | Clean | PASS |
| Missing `INF_FIN.prm` | Exits `1` | PASS |
| BOM + CRLF + trailing spaces in `INF_FIN.prm` | Handled | PASS |
| Command 2: Zip contains ONLY the 6 rejected CSVs (no `.lst`, no paths), cleans up temp `.zip`, passes To/CC to `mailx`, skips when reject `.lst` is empty | Clean | PASS |

To re-run tests locally:
```sh
/Users/sathishkumar/Documents/MACMIX/Miami_work/Dec_2026/run_tests.sh
```

