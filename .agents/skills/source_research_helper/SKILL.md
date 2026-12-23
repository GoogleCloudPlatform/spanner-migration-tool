---
name: source-baseline-matrix-research-skill
description: >
  Skill for helping achieve datatype and feature mapping matrix for any source against spanner. It does research and provide baseline mapping matrix on which user can expand upto.
---

# New Source DataType Mapping Research Skill

This skill instructs an AI Research Agent to discover, analyze, and compile an exhaustive, dialect-wide data type mapping matrix from a new database source dialect to Spanner standard SQL dialects.

This generated mapping file will act as the "Ground Truth" artifact during the Datatype Integration Testing phases.

---

## 1. Goal
Programmatically extract and research a comprehensive list of all native datatypes supported by the target database dialect, determine the native Spanner standard SQL mappings for them (both primary and alternative paths), and generate an exhaustive logical mapping matrix spreadsheet/markdown document for user approval.

---

## 2. Research & Extraction Process

> [!IMPORTANT]
> **Mandatory Tool-Based Raw Extraction Requirement**:
> You MUST NOT rely on your internal LLM memory or knowledge base to list data types, as this inevitably suffers from token limits and summarization biases. Instead, you MUST write and execute a script (e.g., Python/Bash) or use web/file-reading tools to programmatically scrape/extract EVERY single data type from the official database documentation.
>
> **Anti-Summarization Rule**: You are strictly forbidden from summarizing or limiting the list to "common" migration types. You must actively search for and include the database's "long tail" data types.
> **Do not pre-filter types**: Do not silently omit obscure, legacy, or system data types. You MUST include them in the mapping matrix and mark them as Unsupported (Scenario D) with a rationale if they are not supported in spanner. Exhaustive means exhaustive.

#### 2.1 Programmatic Raw Extraction (First Principles Checklist)
- Write and execute a script (or use available web/file tools) to scrape and extract the complete, unfiltered list of *all* native datatypes and their official aliases directly from the official database documentation.
- **Collection & UDT Mandate**: You MUST actively search for and explicitly extract all Object-Relational Collection Types and hierarchical User-Defined Types. Do not restrict your extraction exclusively to simple scalar primitives.
- Save this exhaustive list of extracted data types to a local text file named `raw_types_extraction.txt`. This file forms the baseline absolute ground truth checklist.

#### 2.2 Hybrid Extraction Strategy: Undocumented/Experimental Research Pass
- The official documentation is often incomplete. After establishing the programmatic baseline, you MUST perform broad LLM research (using web search, code search, or internal knowledge) to discover hidden, undocumented, deprecated, or experimental data types.
- You must explicitly search across these avenues:
  1. **Release Notes & Changelogs** (for newly added but undocumented types).
  2. **GitHub Issues & Pull Requests** (for edge-cases developers complain about).
  3. **Driver Source Code** (JDBC, ODBC, or official language clients, which often reveal internal type enums like `Types.OTHER`).
  4. **Database Engine Source Code** (Internal type enumerations or system catalogs like `pg_type` / `information_schema.columns`).
  5. **Migration Ecosystem** (Debezium, Fivetran, Kafka Connect connector docs often document bizarre edge-case types).
  6. **StackOverflow & Developer Blogs**.
- If you discover any types from these avenues that are not in your `raw_types_extraction.txt` baseline, you MUST append them to the file.

#### 2.3 Programmatic Validation
- Read the final augmented `raw_types_extraction.txt`. You MUST generate exactly one row in the mapping table for every single line in that file.
- Reconcile and group the types into standard categories:
  - Numeric Types
  - Character/String Types
  - Binary/LOB Types
  - Temporal Types
  - Boolean Types
  - Array/Collection Types
  - JSON/XML Types
  - Geometric/Spatial Types
  - Network Address Types
  - UUID/Identifier Types
  - Range & Multirange Types
  - User-Defined & Custom Types
  - System/Internal Types

#### 2.4 Discover Alternative Mappings in Conversion Code & Public Dialects
- Analyze the Dataflow template's (repository: https://github.com/GoogleCloudPlatform/DataflowTemplates) generic conversion classes (e.g., `GenericRecordTypeConvertor.java` and `AvroToValueMapper.java`) to understand what alternative mappings are supported via user overrides.
- **Leverage Public Mapping References (Cheat Sheets):** Research how mature open-source projects or JDBC drivers map the type:
  - **JDBC Driver Type Mappings**: Check how the JDBC driver handles the type (e.g., mapping IPADDRESS to binary format).
  - **Beam SchemaUtil**: Check `org.apache.beam.sdk.io.jdbc.SchemaUtil` to see how Beam maps standard JDBC types.
- For every supported type, identify **ALL viable, structurally valid alternative Spanner mappings** (Scenario B) based on this research. Do not limit to just one alternative; list all possible fallback types (e.g., `INT64`, `STRING`, `FLOAT64` for numerical fallbacks).

#### 2.5 Precision, Scale & Length Boundary Analysis (Mandatory for Parameterized Types)
Many source databases define parameterized types (especially numeric types with precision/scale, parameterized floating-point types, and bounded string/binary types) whose optimal Spanner target type and overflow risk depend on precision, scale, or length. **Do NOT collapse all precision/scale variants of a parameterized type into a single generic row.**

You MUST evaluate every parameterized type against **Cloud Spanner's exact bounds in both GoogleSQL and PostgreSQL dialects**:
1. **Scaled / Exact Numeric Types (fixed-point / decimal / arbitrary-scale numeric types):**
   - **Integer-fitting tier (`scale <= 0` and integer digits `p - s <= 18`):** Guaranteed to fit Spanner `INT64` / `PG.INT8` without overflow (the 19-digit max `9223372036854775807` cannot hold all 19-digit values, so 18 is the safe threshold). Suggest `INT64` / `PG.INT8` as the default mapping.
   - **Within-Spanner-NUMERIC tier (`0 <= scale <= 9` and `p - s <= 29`, including `scale <= 0` with `19 <= p - s <= 29`):** Fits GoogleSQL `NUMERIC` (29 integer digits, 9 fractional digits) and PostgreSQL `PG.NUMERIC` (arbitrary precision) without overflow. Suggest `NUMERIC` / `PG.NUMERIC` cleanly.
   - **Exceeds-GoogleSQL-NUMERIC / Unconstrained tier (`p - s > 29`, `scale > 9`, or bare unconstrained numeric with no precision):** Exceeds GoogleSQL `NUMERIC` bounds (overflow or fractional rounding risk in GoogleSQL), whereas PostgreSQL `PG.NUMERIC` supports arbitrary precision. Suggest `NUMERIC` / `PG.NUMERIC` (or `STRING` if mandated by source semantics) and explicitly document the GoogleSQL-only overflow/rounding risk in `Notes`.
   - **Catalog aliases with missing precision and zero scale:** Check whether the source catalog normalizes integer aliases into a numeric type with NULL/omitted precision and scale `0`. Emit a dedicated row for such aliases so they are not misclassified as bare unconstrained decimals.
   - **Fixed-scale currency types:** Keep currency types distinct from generic scaled numeric types if they always represent fractional amounts and should stay `NUMERIC` rather than splitting into `INT64`.
2. **Parameterized Floating-Point Types:**
   - Compare the source type's binary or decimal precision against IEEE 754 `FLOAT64` (53-bit significand) and `FLOAT32` (24-bit significand). When a parameterized float can exceed 53 binary bits, split the mapping into the lossless range (`FLOAT64` cleanly) vs the wider range (`FLOAT64` with a precision-loss note).
3. **Character & Binary Length Semantics:**
   - Verify whether the source system catalog reports string lengths in **characters** vs **bytes** (Spanner `STRING(n)` is measured in characters; `BYTES(n)` is in bytes) and document the exact catalog column to read.
   - Identify unbounded / maximum-length sentinel values (such as negative sentinel lengths) and verify whether the source type's maximum capacity exceeds Spanner's cell limits (`STRING(2621440)` / `BYTES(10485760)`).
   - Identify bounded or fixed-width binary types and note that Spanner PostgreSQL `PG.BYTEA` does not accept a length bound.
4. **Emit Separate Rows Per Tier:** Whenever a source type's default Spanner type or overflow/precision behavior changes by precision or scale, create **separate rows** in the Data-Type Mapping Matrix with the precision/scale predicate explicitly in `Source Database Type / Alias` (e.g., `DECIMAL(p, s) [s<=0, p-s<=18]`, `DECIMAL(p, s) [0<=s<=9, p-s<=29]`, `DECIMAL(p, s) [p-s>29 or s>9]`). The downstream implementation skill reads these rows directly to build its precision classifier.

## 3. Creating the Logical Type Mapping Table
Construct a markdown table containing exactly these columns:
- `Mapping Category`
- `Source Database Type / Alias`
- `Is Source Datatype Supported as PK?`
- `Spanner GoogleSQL Default Datatype`
- `Spanner GoogleSQL Default Datatype If Column is PK`
- `Spanner GoogleSQL Alternative Datatypes`
- `Spanner PostgreSQL Default Datatype`
- `Spanner PostgreSQL Default Datatype If Column is PK`
- `Spanner PostgreSQL Alternative Datatypes`
- `Datastream Support Status`
- `Edge Cases for Smoke Test`
- `Notes`

#### Column Definitions & Constraints
- **Mapping Category & Source Database Type / Alias:** Group the types logically and list the exact native type or alias from the source database.
- **Is Source Datatype Supported as PK?:** You MUST explicitly verify whether the source database natively allows this exact datatype to be designated as a Primary Key (or part of a composite primary key) within the source architecture. Output 'Yes' or 'No'.
- **Spanner GoogleSQL & PostgreSQL Default Datatype:** Identify the safest, most logical 1-to-1 default mapping for *both* dialects independently (observing syntax limits like `NUMERIC` vs `PG.NUMERIC`).
- **The "Default Datatype If Column is PK" Fallback Logic:** You MUST explicitly execute a web search against the official Google Cloud documentation to verify if your proposed Spanner equivalent datatype is legally permitted in a Primary Key or Key Column. You must verify this for BOTH the GoogleSQL and PostgreSQL dialects independently because they deliberately contain divergent constraints. If the source datatype CAN be used as a PK, but your proposed Spanner Default Datatype is evaluated as illegal for a PK based on the official documentation, you MUST output a safe Spanner fallback type here (chosen from your alternatives). If the default is evaluated as safe for PKs, simply mirror the default type here. If the source datatype CANNOT be used as a PK natively, simply output 'N/A' (Not Applicable) for this column.
- **Spanner GoogleSQL & PostgreSQL Alternative Datatypes:** List ALL viable, structurally valid alternative mappings for both dialects.
- **Datastream Support Status:** Because our live templates rely on Datastream, you MUST explicitly verify each datatype against the official Google Cloud Datastream replication support documentation. If Datastream cannot currently pull this source datatype natively, we cannot migrate it in live pipelines. Mark this explicitly as 'Supported' or 'Unsupported' based purely on Datastream's capabilities.
- **Edge Cases for Smoke Test:** You MUST explicitly perform research to definitively understand the specific architectural limits of the source database datatype first (evaluating the strict max precision bounds of a dialect's temporal type, or the max-byte boundary of its numeric type). Based purely on those discovered source limits, you MUST output an array of the *literal, raw test values* themselves that represent the extreme boundaries and edge cases. Do not write text instructions or hypotheses. These values will be extracted and directly fed into a downstream automated test runner. You MUST provide these test values for ALL datatypes, even if the type is marked as 'Unsupported' by Datastream or Spanner natively, so the testing pipeline can validate rejection handling or explicit workaround logic.
- **Notes:** You MUST explicitly document in this column:
  1. Whether the Spanner mapping is a straightforward native 1-to-1 translation, OR the precise workaround/length/precision rule required (e.g., character-vs-byte length catalog column, unbounded-length sentinel handling, fixed byte width, storing a geometric shape as text/JSON).
  2. **Factual semantic, range, or precision loss per dialect** so the downstream SMT implementation skill can attach the appropriate schema warnings — specifically note:
     - **Numeric overflow or precision loss:** exceeds GoogleSQL `NUMERIC(29,9)` (GoogleSQL only; PG `NUMERIC` is arbitrary precision), unsigned integer overflow into signed `INT64`, or float precision > 53 binary bits.
     - **Cell-size / LOB overflow:** source maximum size exceeds Spanner's 10MB cell limit (large text, binary, or document types).
     - **Widening:** narrower integer types mapped to 8-byte `INT64`, interval/duration or row-identifier types mapped to unbounded strings.
     - **Temporal semantics:** timezone-naive date/time mapped to an absolute instant (`TIMESTAMP`/`TIMESTAMPTZ`), vs timezone-aware type whose stored UTC offset/region is dropped in Spanner.
     - **Other semantic loss:** unmigratable external locators or proprietary opaque types, fixed-width character blank-padding loss, or PostgreSQL `BYTEA` dropping bounded byte lengths.
  *(Do NOT hard-code Go enum names in the matrix; describe the factual behavior so the matrix remains source-truth reusable across SMT, Dataflow, and docs.)*

*Note: Do not put citations or sources inside the table itself. Instead, create a dedicated **"Citations & Sources"** section at the bottom of the artifact to list all URLs, JDBC docs, internal repos, and ecosystem tools you referenced during your research.*

## 4. Feature Support Discovery

> [!IMPORTANT]
> **Anti-Hallucination Rule**: You are strictly forbidden from relying on your internal LLM memory to evaluate feature support. You MUST use search tools to locate official documentation for every single feature before mapping it.

### 4.1 The Master Validation List & Strict Categorization Taxonomy
You must explicitly research and evaluate the source database for all of the critical architectural features listed below. 

**Strict Category Names:** When populating the `Category` column in the matrix, you MUST strictly use exactly these 5 bolded category strings for the items listed beneath them. Downstream automated templates rigidly parse this output expecting these exact category strings. 
However, **you are NOT restricted to only these categories.** You must research other core database functionalities (e.g., Stored Procedures, Views, Row-Level Security) or proprietary edge cases, map them to `Others` category, and append them to the report alongside these mandatory minimums.

1. **Constraints**:
   - Foreign Key Referential Actions (`ON DELETE CASCADE` IS supported in Spanner GoogleSQL & PostgreSQL; `ON UPDATE` is `NO ACTION` only, and other actions map to `NO ACTION`).
   - Deferred / Deferrable Constraints.
   - Check Constraints (including whether the engine represents `NOT NULL` constraints as check constraints, and its identifier-quoting / string-escaping syntax).
   - Unique Constraints (single-column & composite, nullable vs `NOT NULL`, and how they appear in system catalogs vs indexes).
   - Disabled, Untrusted, or Unvalidated Constraints (FKs & CHECKs).
2. **Indexes**:
   - Primary-Key Backing Indexes vs Wider PK-Enforcing Indexes (whether the engine exposes a PK's underlying index in index catalogs, and whether a wider index can back a PK).
   - Descending (`DESC`) Index Key Columns & Stored / Included Columns.
   - Partial / Filtered Indexes (noting whether a `UNIQUE` index filtered strictly by `IS NOT NULL` on all key columns matches Spanner PostgreSQL's native behavior).
   - Function-Based / Expression Indexes (and whether the engine creates hidden system columns for them).
   - Disabled, Unusable, or Hypothetical Indexes.
   - Specialized / Non-B-Tree Index Types (Bitmap, Full-Text, Vector, XML, Spatial, Columnstore, Hash, Domain, Clustered/LOB/etc.).
3. **Transactions**: Transaction Isolation Levels (vs Strict Serializability), Pessimistic Locking (`SELECT FOR UPDATE`), Autonomous Transactions.
4. **Storage**:
   - Table Partitioning (Range/Hash/List), Temporary Tables (Global vs Session).
   - Engine-Internal / Backing Tables & Hidden / System / Unused Columns (any auxiliary tables or system-generated columns exposed in metadata catalogs) — document exact catalog filters and any **server-version differences** across supported versions.
   - Default Value Expressions (literals, `NULL`, current-time functions, boolean defaults, sequence defaults) & Generated / Virtual / Computed Columns (`STORED`/`VIRTUAL`).
   - Column Collations (default vs non-default, binary vs non-binary), Dynamic Data Masking, Temporal Tables / System Versioning, Table & Column Comments / Metadata Descriptions.
   - Multi-Schema & Schema-Owner Separation (whether the login user can differ from the target schema owner, and how special-character or dotted identifiers behave).
   - **Supported Source Versions:** Explicitly document the target source database versions to support (oldest through newest) so downstream implementation and testing skills know which system-catalog versions must be handled and verified.
   - **Sharded Migration Support:** Explicitly evaluate whether sharded schema migration in SMT is in scope for this source (`Supported` or `Unsupported`; data migration is handled outside SMT in data migration pipelines).
   - Time Travel/Flashback, Change Data Capture (CDC), Object-Relational Collections.
5. **Identity**:
   - Standalone Sequences (including sequence-backed column defaults and case-sensitivity / quoting rules).
   - Identity Columns / Auto-increment (including start/seed and increment options, and whether the engine permits identity on non-integer types).
   - UUID Generation.

### 4.2 Programmatic Citation Validation & Matrix Construction
- You must create a feature matrix constructed with the following exact column headers to account for Spanner's dual-dialect nature:
  - `Category`
  - `Feature Supported in Source`
  - `Spanner GoogleSQL Equivalent Feature` (If supported in Spanner GoogleSQL natively or via workaround, output the explicit Spanner feature name. If not, output 'Unsupported')
  - `Notes (Spanner GoogleSQL)` (Dedicated architectural space to document limitations, workarounds, or application-tier refactoring requirements specific to Spanner GoogleSQL)
  - `Spanner PostgreSQL Equivalent Feature` (If supported in Spanner PostgreSQL natively or via workaround, output the explicit Spanner feature name. If not, output 'Unsupported')
  - `Notes (Spanner PostgreSQL)` (Dedicated architectural space to document limitations, workarounds, or application-tier refactoring requirements specific to Spanner PostgreSQL)
  - `Source DB Documentation URL` (Direct citation proving the source database's behavior)
  - `Spanner Documentation URL` (Direct citation proving Spanner's side of the support claim across dialects)
- For every feature evaluated, you MUST populate both URL columns using search tools to prevent relying on internal LLM memory. Where a feature has tricky system-catalog extraction or server-version differences (e.g., catalog views added in newer versions, or disabled/hidden flags), note the exact catalog views/flags in the `Notes` columns so the implementation skill can query them accurately.

### 4.3 Open-Ended Proprietary Discovery
- After completing the Master List, you must proactively execute searches for the source database's *"Architecture Overview"* or *"Release Notes"*.
- You must discover and append **at least 3 wildly unique or proprietary features** specific to this source dialect that were not mentioned in the Master List, ensuring we do not miss undocumented edge cases.

## 5. Dual-Format Artifact Generation & User Approval
1. **Store the Draft Baseline Artifacts (Dual Formats)**:
   - **Datatype Matrix**: Create the markdown version (`<source_dialect>_datatype_mapping_matrix.md`) and automatically export it as a strict CSV (`<source_dialect>_datatype_mapping_matrix.csv`).
   - **Feature Matrix**: Create the markdown version (`<source_dialect>_feature_mapping_matrix.md`) and automatically export it as a strict CSV (`<source_dialect>_feature_mapping_matrix.csv`).
   - *Rule*: Rigorously wrap CSV fields inside double-quotes (`""`) to prevent delimiter breakage from commas or newlines.
2. **User Confirmation Block**:
   - Present the Markdown mapping tables visually to the user.
   - Inform the user that the corresponding `.md` and `.csv` formats have been saved to the workspace.
   - Stop and ask the user to confirm/approve the mappings or provide custom overrides.
3. **Apply Overrides & Verify**:
   - If the user suggests any changes, update **both** the `.md` and `.csv` files immediately to reflect the feedback.
   - Once the user explicitly approves the artifacts, confirm they are ready to be passed downstream.
