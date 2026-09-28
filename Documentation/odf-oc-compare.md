# ODF-OpenShift Comparator Script Documentation

## Overview
The `odf-oc-compare.py` script compares OpenShift namespaces with ODF (OpenShift Data Foundation) RBD images to identify orphaned lab GUIDs. It discovers active lab environments from OpenShift and compares them with ODF storage volumes to find orphaned storage that can be safely cleaned up.

## Execution Flow
```
main() → OdfOpenShiftComparator.run_comparison() → connect_odf() → discover_namespace_guids() → discover_volume_snapshot_contents() → discover_persistent_volumes() → discover_rbd_namespaces() → discover_odf_guids() → compare_and_find_orphans() → check_empty_labs() → generate_report() → generate_cleanup_script()
```

### High-Level Execution Flow Diagram

```mermaid
graph TD
    A["Connect to ODF Cluster"] --> B["Discover Namespace GUIDs"]
    B --> B2["Discover VolumeSnapshotContents (non-fatal)"]
    B2 --> B3["Discover PersistentVolumes (non-fatal)"]
    B3 --> B4["Discover RBD Namespaces (non-fatal)"]
    B4 --> C["Discover ODF GUIDs (all RBD namespaces)"]
    C --> D["Compare & Find Orphans"]
    D --> D2["Check Empty Labs (PVCs)"]
    D2 --> E["Generate Report"]
    E --> F["Generate Cleanup Script"]
    F --> G["Complete Analysis"]
```

---

## Classes

### 1. `OdfOpenShiftComparator`
**Purpose:** Main orchestrator for comparing ODF volumes with OpenShift namespaces

#### Constructor `__init__()`
- Initializes connection variables and result sets
- Sets up caching for expensive operations (CSI snap lookups, image lists)
- Initializes statistics tracking

#### Key Properties:
- `active_namespace_guids` - Set of GUIDs found in active namespaces
- `odf_guids` - Set of GUIDs found in ODF storage
- `orphaned_guids` - Set of GUIDs present in ODF but not in active namespaces
- `csi_snap_guid_cache` / `csi_vol_guid_cache` - Cache for csi-snap/csi-vol parent lookups
- `parentless_csi_snaps` / `parentless_csi_vols` - Analysis of csi-snaps/csi-vols without parents
- `volume_snapshot_contents` - Cluster's `VolumeSnapshotContent` objects, used to verify real ownership of parentless csi-snaps; `None` means "couldn't load" (callers fail safe into REVIEW), `[]` means "loaded, none exist"
- `persistent_volumes` - Cluster's `PersistentVolume` objects, same idea but for parentless csi-vols (matched via `spec.csi.volumeHandle`)
- `guid_to_namespaces` - Maps each active namespace GUID to the namespace name(s) it was found in
- `empty_labs` - Active namespace GUIDs with zero ODF footprint, checked against real OCP PVCs (see `check_empty_labs()`)
- `rbd_namespaces` - RBD namespaces within the pool (Ceph multi-tenancy, distinct from k8s namespaces) discovered via `discover_rbd_namespaces()`; always includes `''` (the pool's default namespace)
- `odf_guid_namespace` - Maps each ODF-side GUID to the RBD namespace its images were actually found in (`''` = default)
- `empty_rbd_namespaces` - Named RBD namespaces found with zero images and zero trash - no GUID will ever route cleanup here, so they're tracked separately and routed straight to the reaper's namespace-only removal mode

---

## OdfOpenShiftComparator Methods (Execution Order)

### Phase 1: Connection

#### `connect_odf()`
**When:** First step in comparison process
**Purpose:** Establishes connection to ODF cluster using environment variables
**Does:**
- Reads CL_POOL, CL_CONF, CL_KEYRING from environment
- Creates Rados cluster connection and IO context
- Validates client credentials from keyring file
- Returns success/failure status

### Phase 2: Discovery

#### `discover_namespace_guids()`
**When:** After successful ODF connection
**Purpose:** Discovers active lab GUIDs from OpenShift namespaces
**Does:**
- Loads kubeconfig and creates Kubernetes client
- Lists all namespaces in the cluster
- Extracts GUIDs using pattern: `sandbox-{GUID}-*`
- Populates `active_namespace_guids` set
- Updates statistics for namespace discovery

#### `discover_volume_snapshot_contents()`
**When:** After namespace discovery, before ODF discovery
**Purpose:** Loads all `VolumeSnapshotContent` objects so parentless csi-snap ownership can be verified against real Kubernetes state instead of just RBD children
**Does:**
- Lists cluster-scoped `volumesnapshotcontents` via the Kubernetes `CustomObjectsApi`
- Non-fatal on failure: sets `volume_snapshot_contents = None` so callers know to fail safe into `REVIEW` rather than silently treating it as "none exist"

#### `discover_persistent_volumes()`
**When:** After VolumeSnapshotContent discovery, before ODF discovery
**Purpose:** Same idea as above, but for parentless csi-vols - loads all `PersistentVolume` objects so ownership can be checked via `spec.csi.volumeHandle`
**Does:**
- Lists cluster-scoped PVs via the Kubernetes `CoreV1Api`
- Non-fatal on failure: sets `persistent_volumes = None` so callers fail safe into `REVIEW`

#### `discover_rbd_namespaces()`
**When:** After PersistentVolume discovery, before ODF discovery
**Purpose:** Discovers RBD namespaces within the pool (Ceph multi-tenancy, distinct from k8s namespaces) - some provisioners isolate a lab's images into their own RBD namespace instead of the pool's default. Without this, `rbd.RBD().list()`/`trash_list()` only ever see the default namespace and silently miss anything inside a named one.
**Does:**
- Calls `rbd.RBD().namespace_list(ioctx)`, prepends the default namespace (`''`)
- Populates `rbd_namespaces`
- Non-fatal on failure: falls back to `['']` (default namespace only - pre-existing behavior)

#### `discover_odf_guids()`
**When:** After RBD namespace discovery
**Purpose:** Discovers all lab GUIDs from ODF RBD images and snapshots, across every RBD namespace in `rbd_namespaces`
**Does:**
- For each RBD namespace: calls `ioctx.set_namespace(ns)`, lists all active RBD images and trash items in that namespace
- A named namespace with zero images and zero trash is recorded in `empty_rbd_namespaces`
- Processes each image through `_extract_guid_from_image()` (unchanged logic - image names carry the GUID the same way regardless of which RBD namespace they're in)
- Records which namespace each GUID was found in via `_record_odf_guid()` → `odf_guid_namespace`
- Resets the ioctx back to the default namespace when done
- Caches results (namespace-tagged) for performance optimization
- Updates statistics for ODF discovery

#### Helper Methods for Discovery:
- `_record_odf_guid()` - Adds a GUID to `odf_guids` and remembers which RBD namespace it was found in (first-seen wins)
- `_extract_guid_from_image()` - Extracts GUID from image name using regex patterns; for `csi-snap-*`/`csi-vol-*` with no cluster-prefix, delegates to the parent-lookup helpers below (a descendant with a resolvable parent GUID is never treated as parentless)
- `_get_guid_from_csi_snap_parent()` / `_get_guid_from_csi_vol_parent()` - Gets GUID from the image's immediate RBD parent (with caching); triggers the matching `_analyze_parentless_*` call if there's no parent at all
- `_analyze_parentless_csi_snap()` / `_analyze_parentless_csi_vol()` - Analyzes csi-snaps/csi-vols that have no parent; records the current RBD namespace in the analysis dict
- `_check_csi_snap_k8s_ownership()` - For a parentless csi-snap with zero RBD children, matches its UUID against loaded `VolumeSnapshotContent` `snapshotHandle`s to check whether it's still referenced (and whether that reference's namespace is active)
- `_check_csi_vol_k8s_ownership()` - Same idea for a parentless csi-vol, matching its UUID against `PersistentVolume` `spec.csi.volumeHandle`s
- `_extract_guid_from_name()` - Generic GUID extraction utility

### Phase 3: Analysis

#### `compare_and_find_orphans()`
**When:** After both discovery phases complete
**Purpose:** Compares namespace GUIDs with ODF GUIDs to identify orphans
**Does:**
- Performs set subtraction: `odf_guids - active_namespace_guids`
- Populates `orphaned_guids` set
- Updates orphan statistics
- Provides summary of comparison results

#### Analysis Helper Methods:
- `_count_odf_items_for_guid()` - Counts volumes, snapshots, and trash items per GUID (across all RBD namespaces)
- `_order_guids_by_complexity()` - Orders **default-RBD-namespace** orphaned GUIDs by cleanup complexity; named-namespace GUIDs are grouped separately by `_group_namespaced_guids()` instead
- `_group_namespaced_guids()` - Orphaned GUIDs living in a named RBD namespace, grouped by namespace - each group is run through `odf-cleanup.py` with `CL_RBD_NAMESPACE` set, then that namespace is removed if now empty

#### `check_empty_labs()`
**When:** After `compare_and_find_orphans()`
**Purpose:** For active namespace GUIDs with zero ODF footprint, confirms they're genuinely empty rather than a scan gap
**Does:**
- Computes `active_namespace_guids - odf_guids`
- For each such GUID's namespace(s), lists PVCs via the Kubernetes `CoreV1Api`
- For each PVC, looks up its real backing pool via `spec.csi.volumeAttributes.pool` on the matching `PersistentVolume` (from the already-loaded `persistent_volumes` list - no extra API call)
- Classifies: zero PVCs → `CONFIRMED EMPTY`; any PVC backed by the pool this tool is scanning (`CL_POOL`) → `HAS PVCS - REVIEW (same pool...)` (genuinely suspicious); PVCs exist but are all backed by a *different* pool → `HAS PVCS - DIFFERENT POOL (not scanned by this tool)` (expected/benign, e.g. bastion/extra-disk volumes on a separate cephblockpool); listing/lookup failure → `ERROR`/`could not verify pool` variants
- Populates `empty_labs`

### Phase 4: Reporting

#### `generate_report()`
**When:** After orphan analysis
**Purpose:** Generates comprehensive comparison report
**Does:**
- Reports default-RBD-namespace orphaned GUIDs ordered by cleanup complexity
- Separately reports orphaned GUIDs living in a named RBD namespace, grouped by namespace
- Reports named RBD namespaces found completely empty (`empty_rbd_namespaces`) - these are dead weight with nothing routing cleanup to them otherwise
- Analyzes parentless CSI snapshots and volumes with recommendations
- Provides detailed statistics summary
- Categorizes findings for actionable insights

#### `generate_cleanup_script()`
**When:** After report generation
**Purpose:** Creates automated bash script for orphan cleanup
**Does:**
- Generates executable shell script with environment setup
- Orders default-namespace GUIDs by cleanup priority (simple → complex)
- Defaults `DRY_RUN="false"` (live) but prompts for `y/n` confirmation before running anything
- Auto-detects `odf-cleanup.py` and `odf-descendant-reaper.py` at either `./` or `../`/`utils/` so the generated script works whether it's run from the repo root or from `utils/` - no need to copy/move files
- Per default-namespace GUID, runs `odf-cleanup.py` (which now self-handles watcher checks and phantom entries); on failure it's logged to `needs_descendant_review.txt` for manual investigation with `odf-descendant-reaper.py` instead of being retried automatically
- Per named-RBD-namespace GUID (from `_group_namespaced_guids()`), runs the same `odf-cleanup.py`, just with `CL_RBD_NAMESPACE` also set so it opens the right namespace; same failure/logging behavior as the default case. `odf-cleanup.py` itself removes the namespace once it's empty - no separate call needed here
- Per already-empty named RBD namespace (`empty_rbd_namespaces`), calls `odf-descendant-reaper.py` with only `CL_RBD_NAMESPACE` set (its namespace-only mode) to remove the namespace directly - no GUID lives there to otherwise trigger this
- Appends a section per RBD namespace that writes every parentless csi-snap/csi-vol name marked `SAFE TO DELETE` to a file and runs `odf-descendant-reaper.py` in its `CL_CLEANUP_LIST` mode against it, with `CL_RBD_NAMESPACE` set for named-namespace groups (these have no GUID, so `odf-cleanup.py` can't touch them); omitted entirely if there are none
- Script is generated even with zero orphaned GUIDs, as long as there's at least one safe CSI leftover or empty RBD namespace to clean up

---

## Main Entry Point

### `main()`
**Purpose:** Script entry point and configuration validation
**Does:**
- Validates required environment variables (CL_POOL, CL_CONF, CL_KEYRING)
- Configures debug mode
- Creates OdfOpenShiftComparator instance and runs comparison
- Returns exit code based on success/failure

### `run_comparison()`
**Purpose:** Main comparison workflow orchestration
**Does:**
- Coordinates all phases of the comparison process
- Handles exceptions and cleanup
- Ensures proper resource cleanup (connections, IO contexts)

---

## Key Features

### Discovery Capabilities
- **Namespace Pattern Matching:** Extracts GUIDs from `sandbox-{GUID}-*` namespace patterns
- **ODF Volume Recognition:** Identifies volumes using `{ocp4-cluster|openshift-cluster}-{GUID}-{UUID}` patterns (current + legacy cluster-name prefixes)
- **VolumeSnapshotContent Discovery:** Loads cluster-scoped VSCs to verify real ownership of parentless csi-snaps
- **PersistentVolume Discovery:** Loads cluster-scoped PVs to verify real ownership of parentless csi-vols
- **RBD Namespace Discovery:** Scans every RBD namespace in the pool (Ceph multi-tenancy, distinct from k8s namespaces), not just the default one - some provisioners isolate a lab's images into their own namespace
- **CSI Snapshot/Volume Handling:** Processes both via parent relationships
- **Trash Item Analysis:** Includes deleted/trashed items in discovery

### Performance Optimizations
- **CSI Snap Caching:** Prevents repeated parent lookups for CSI snapshots
- **Image List Caching:** Reuses expensive RBD list operations
- **Deferred Analysis:** Orders operations to minimize RBD API calls

### Analysis Features
- **Orphan Detection:** Identifies storage without corresponding active namespaces
- **Complexity Ordering:** Prioritizes cleanup by complexity (volumes → snapshots → trash)
- **Parentless Analysis:** Special handling for CSI snapshots without parents
- **Dependency Tracking:** Analyzes parent-child relationships

### Output Generation
- **Detailed Reporting:** Comprehensive analysis with actionable recommendations
- **Automated Scripts:** Generates ready-to-run cleanup scripts, live by default with a confirmation prompt
- **Safety Features:** `odf-cleanup.py` self-handles watchers/phantoms; manual-review logging for anything it still can't resolve; `odf-descendant-reaper.py`'s `CL_CLEANUP_LIST` mode re-verifies watchers/children fresh before removing any SAFE TO DELETE CSI leftover
- **Progress Tracking:** Statistics and status reporting throughout process

---

## Workflow Decisions

### GUID Extraction Decision

#### Decision Mechanisms:
- **Primary Pattern:** follows `VOLUME_GUID_PATTERN`
- **Secondary Pattern:** CSI snapshot parent lookup for indirect GUID discovery

#### Strategy:
- **Direct Extraction:** Use regex pattern matching for volume names
- **Parent Relationship:** For CSI snapshots, examine parent volume for GUID
- **Caching Logic:** Cache parent lookups to avoid repeated RBD API calls
- **Fallback Analysis:** Analyze parentless CSI snapshots separately

#### **Key Point:**
GUID extraction relies on **consistent naming patterns** established by OpenShift storage provisioning. The system handles both direct naming and parent relationships to ensure complete discovery coverage.

### CSI Snapshot Parent Relationship Decision

#### Decision Mechanisms:
- **Cache Check:** First check `csi_snap_guid_cache` for previous lookups
- **Parent Lookup:** Use RBD `parent_info()` to find parent volume
- **Parentless Detection:** Identify snapshots without parent relationships

#### Strategy:
- **Performance-First Approach:** Always check cache before expensive RBD operations
- **Comprehensive Analysis:** For parentless snapshots, analyze children and dependencies
- **Recommendation Engine:** Provide actionable recommendations for parentless snapshots

#### **Key Point:**
The caching strategy prevents **performance degradation** from repeated RBD API calls while ensuring comprehensive analysis of complex snapshot relationships.

### Orphan Complexity Ordering Decision

#### Decision Mechanisms:
- **Item Type Analysis:** Count volumes, snapshots, and trash items per GUID
- **Complexity Categorization:** Group by cleanup difficulty
- **Priority Assignment:** Order from simple to complex cleanup scenarios

#### Strategy:
- **Priority 1:** Volumes only (safest, simplest cleanup)
- **Priority 2:** Volumes + snapshots (moderate complexity)
- **Priority 3:** Volumes + snapshots + trash (highest complexity)
- **Safety-First Ordering:** Process simple cases first to minimize risk

#### **Key Point:**
Complexity ordering ensures **progressive risk management** by handling simple, low-risk orphans first before moving to complex scenarios that may require manual intervention.

### Cleanup Script Generation Decision

#### Decision Mechanisms:
- **Orphan Count Check:** Only generate script if orphans exist
- **Environment Replication:** Use current environment variables as template
- **Safety Integration:** Confirmation prompt before doing anything destructive

#### Strategy:
- **Template-Based Generation:** Create executable script with proper environment setup
- **Live By Default, Gated:** `DRY_RUN="false"` is the default, but the script always prompts for `y/n` confirmation before doing anything destructive
- **Single Tool Per GUID:** Just runs `odf-cleanup.py` - it now handles watcher checks and phantom entry cleanup itself, so no separate fallback tool is invoked automatically
- **Manual Review Logging:** Any GUID `odf-cleanup.py` can't resolve is appended to `needs_descendant_review.txt` for manual investigation with `odf-descendant-reaper.py`, instead of being retried automatically
- **Progressive Execution:** Process by priority levels with clear separation

#### **Key Point:**
Script generation defaults to actually completing the cleanup rather than just previewing it, but never proceeds without an explicit `y/n` confirmation, and never silently drops a GUID it couldn't resolve. `odf-descendant-reaper.py`'s GUID-based chain-walking (`analyze_guid()`) is intentionally kept out of the automated path - it remains a standalone manual diagnostic tool for cases `odf-cleanup.py` genuinely can't resolve on its own. Its separate `CL_CLEANUP_LIST` mode *is* wired into the generated script, but only for the parentless CSI leftovers this tool already verified via Kubernetes ownership - `odf-cleanup.py` is GUID-scoped and can't reach GUID-less images anyway.

### Parentless CSI Snapshot/Volume Analysis Decision

`csi-snap-*` and `csi-vol-*` are both handled the same way - only the Kubernetes object checked differs (`VolumeSnapshotContent` vs `PersistentVolume`). A descendant found via a resolvable RBD parent is never treated as parentless in the first place; this analysis only runs when the immediate parent lookup finds nothing.

#### Decision Mechanisms:
- **Child Discovery:** Use RBD `list_descendants()` to find children
- **GUID Analysis:** Extract GUIDs from child names
- **Active Status Check:** Compare child GUIDs against active namespace GUIDs
- **Kubernetes Ownership Check:** For the zero-children case, verify against real `VolumeSnapshotContent` (csi-snap) or `PersistentVolume` (csi-vol) objects instead of trusting the RBD-only signal
- **Recommendation Logic:** Provide action recommendations based on analysis

#### Strategy:
- **Child-Based Classification:** Determine safety based on child image activity first
- **KEEP Recommendation:** If any children belong to active namespaces
- **REVIEW Recommendation:** If children exist but are orphaned
- **Zero-Children Case Needs Verification:** Zero RBD children doesn't mean zero owners - a live object can still reference this image with no clone ever made from it. The two image types are verified differently, since `CL_POOL` is always `ocpv-tenants` in practice (guest-cluster-only external ODF):
  - **csi-snap:** `_check_csi_snap_k8s_ownership()` matches against real `VolumeSnapshotContent` objects on the host. This has the same host-only-visibility blind spot as a guest-cluster PV check would (a guest's VSCs are just as invisible to the host kubeconfig as its PVs) - it stays trustworthy anyway because a genuinely parentless-and-childless csi-snap isn't explained by any real workflow in these labs (they always clone *from* a snap they create), independent of what this check finds:
    - **KEEP:** a matching VSC exists and its namespace is still active
    - **REVIEW:** a matching VSC exists but its namespace is orphaned (delete the VSC too)
    - **REVIEW (fail-safe):** VSCs couldn't be loaded at all - can't verify, so don't risk it
    - **SAFE TO DELETE:** no matching VSC reference found
  - **csi-vol:** the host's own `PersistentVolume`s are never backed by `ocpv-tenants` (it's guest-cluster-only, so a host-side PV search is structurally guaranteed to find nothing regardless of real ownership - there is no host-side ownership check for csi-vol). `_check_fencing_key_guid()` decides the outcome instead, using Ceph-CSI's own NetworkFence metadata (`.rbd.csi.ceph.com/{clientaddress,userid}/<volumeHandle>/<nodeName>`), whose node name follows the host's own VM-naming convention and so carries the lab GUID even for external-ODF volumes:
    - fencing metadata found, embedded GUID matches an active namespace → **REVIEW** (lab still exists)
    - fencing metadata found, embedded GUID matches no active namespace → **SAFE TO DELETE** (the whole lab is gone - the guest-internal PVC namespace/name is irrelevant)
    - no fencing metadata at all → **REVIEW** (absence isn't evidence either way)
- **ERROR Handling:** if opening the image itself fails (not just the ownership check), `_check_phantom_entry()` checks for a known corruption pattern - `rbd_id.<name>` exists but `rbd_header.<id>` is missing, i.e. no real image data behind it. A confirmed phantom is **SAFE TO DELETE** (nothing to weigh ownership of); anything else stays **ERROR - could not analyze**. `odf-descendant-reaper.py`'s `CL_CLEANUP_LIST` mode already self-heals phantom entries, so this is enough to get them auto-cleaned instead of silently falling out of the generated script.

#### **Key Point:**
Parentless analysis no longer treats "zero RBD children" as sufficient grounds for deletion. csi-snap is cross-checked against real `VolumeSnapshotContent` objects on the host; csi-vol relies on Ceph-CSI's own fencing metadata instead, since the host has no way to see a guest cluster's own `PersistentVolume` objects.

### Empty Lab Verification Decision

#### Background:
`active_namespace_guids - odf_guids` can be non-trivial (e.g. dozens of GUIDs) - namespaces exist with no matching ODF volume at all. This could mean the lab genuinely never provisioned storage, or it could be a sign of a scanning gap. Confirmed live that labs also get `bastion-<guid>`/`extradisk<guid>` PVCs on a completely separate pool (`ocs-storagecluster-cephblockpool`) that this tool never scans (`CL_POOL` is one pool at a time) - so "has PVCs" alone isn't sufficient evidence of a problem; which pool those PVCs are actually backed by is what matters.

#### Decision Mechanisms:
- **PVC Check:** List PVCs in each such GUID's namespace(s) via `CoreV1Api`
- **Pool Cross-Reference:** For each PVC, resolve its real backing pool via the matching `PersistentVolume`'s `spec.csi.volumeAttributes.pool` (using the already-loaded `persistent_volumes` list)
- **Zero PVCs:** Confirms the lab is genuinely empty - not just missed by the ODF-side scan
- **Same-Pool PVCs Found:** Flags for manual review - this pool is the one this tool scans, so a PVC on it with no matching ODF GUID is unexpected and worth investigating directly
- **Different-Pool PVCs Only:** Not flagged as suspicious - expected/benign, just out of scope for this tool (e.g. bastion/extra-disk volumes)

#### **Key Point:**
This check is about **confidence, not cleanup** - there's nothing to delete here (no ODF volumes exist for these GUIDs in the scanned pool), it just confirms the "no footprint" GUIDs are legitimately empty (or backed by a pool this tool was never meant to touch) rather than silently trusting a difference of two sets.

### RBD Namespace Awareness Decision

#### Background:
RBD namespaces are a Ceph-level multi-tenancy feature *within* a single pool (distinct from k8s namespaces) - `open_ioctx(pool)` alone only ever operates in the pool's default namespace. Confirmed live on `ocpv-tenants`: 57 RBD namespaces exist (named after the k8s namespace, e.g. `sandbox-{guid}-ocp4-cluster`), most empty, but a handful hold real images/trash - all invisible to `rbd.RBD().list()`/`trash_list()` without an explicit `set_namespace()` call. These were traced to a different provisioner (interactive labs / zero-touch items) that isolates each lab into its own RBD namespace; that lab type is never targeted by `odf-cleanup.py`'s automated per-GUID job.

#### Decision Mechanisms:
- **Scope Confirmed With User:** `_odf-cleanup.sh` (the auto-triggered prod job) is never triggered for this lab type, so it's left untouched - but `odf-cleanup.py` itself (the repo/dev version) gained `CL_RBD_NAMESPACE` support too, so the generated script can reuse its full pipeline instead of reimplementing a subset of it elsewhere
- **Namespace Discovery:** `discover_rbd_namespaces()` lists all RBD namespaces up front, non-fatally
- **Namespace-Tagged Discovery:** `discover_odf_guids()` loops `set_namespace()` over every RBD namespace, reusing the exact same GUID-extraction logic per namespace (image naming convention is identical inside a named namespace - confirmed live)
- **Same Tool, Namespace-Scoped:** named-namespace orphaned GUIDs go through the same `odf-cleanup.py` as default-namespace ones (`process_namespaced_guid()` mirrors `process_guid()`), just with `CL_RBD_NAMESPACE` also set - reusing its full discovery/trash-restore/phantom-repair pipeline instead of duplicating a subset of it in the reaper
- **Namespace Itself Is Cleaned Up Too:** `odf-cleanup.py` gained its own `_remove_namespace_if_empty()`, called right before it reports success - so a named-namespace GUID cleanup removes the namespace itself in the same run, no separate script step needed. A named RBD namespace with zero images/trash from the start (`empty_rbd_namespaces`, no GUID ever lived there) still goes through the reaper's namespace-only mode via `remove_empty_namespace()`, since there's nothing for `odf-cleanup.py` to run against

#### Strategy:
- **No Changes to `_odf-cleanup.sh`:** the auto-triggered prod job is never invoked for this lab type, so it's left untouched - `odf-cleanup.py` (repo/dev version) is the one that gained `CL_RBD_NAMESPACE` support and its own namespace-removal logic, same single `ioctx.set_namespace()` call pattern as the reaper already had
- **Reaper Kept Its Own `CL_RBD_NAMESPACE`:** still used for `remove_empty_namespace()` (namespaces with no GUID to clean at all) and `CL_CLEANUP_LIST` (parentless CSI leftovers have no GUID, so `odf-cleanup.py` can't reach them), and as the manual fallback tool when `odf-cleanup.py` fails - same role it already has for default-namespace GUIDs
- **Same Split Applies to CSI Leftovers:** `safe_csi_leftovers_by_ns` groups parentless csi-snap/csi-vol `SAFE TO DELETE` entries by their RBD namespace too, since the reaper's `CL_CLEANUP_LIST` mode also needs `CL_RBD_NAMESPACE` set correctly per group
- **No Namespace Left Behind:** whether a namespace held an orphaned GUID, safe CSI leftovers, or nothing at all, every path through the generated script ends with that namespace's content gone and the namespace itself removed - never just "images cleaned up, empty container left behind"

#### **Key Point:**
This gap wasn't a bug in the existing GUID-matching logic - it was a scope gap in *which images the pool's ioctx could even see* in the first place. Fixing it required no new GUID-extraction heuristics (namespaced images use the exact same naming convention), just namespace-aware discovery plus a one-line `set_namespace()` addition to whichever tool needed to reach a given namespace: `odf-cleanup.py` for GUID cleanup (and removing its own now-empty namespace), `odf-descendant-reaper.py` for namespaces with no GUID at all, manual fallback, and GUID-less CSI leftovers.