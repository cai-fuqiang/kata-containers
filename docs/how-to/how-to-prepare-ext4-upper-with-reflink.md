# How to use a Pod-shared reflink upper with Nydus

## Overview

This mode combines Dragonball's built-in Nydus RAFS lower with one reflink
ext4 upper and one writable block device per Kata Pod. No standalone nydusd
process is involved: `runtime-rs` mounts each container's Nydus image through
Dragonball's built-in Nydus backend, and the agent mounts the Pod's ext4 device
once and gives each business container its own OverlayFS `fs` and `work`
directories. Container contents are isolated even though they share the disk
and its capacity.

The snapshotter continues to own image preparation and per-container active
snapshots. At commit time, its consumer exports the target container upper
into a snapshot upper and invokes the snapshotter diff service.

The intended target setup is Linux KVM, Dragonball, `inline-virtio-fs` with the
built-in Nydus backend, Nydus RAFS v6 images and guest OverlayFS. This branch
currently has compile and unit-test coverage only; guest-level acceptance has
not been run for this design. The feature uses hypervisor configuration rather
than Pod annotations.

## Enable the feature

Set the following values under `[hypervisor.dragonball]` in the generated
Dragonball configuration:

```toml
[hypervisor.dragonball]
shared_fs = "inline-virtio-fs"

ext4_upper_template = "/var/lib/kata/ext4-upper/templates/base.ext4"
ext4_upper_dir = "/var/lib/kata/ext4-upper/instances"
ext4_upper_allow_copy = false
```

Both paths are read when an inline-virtio-fs Nydus business container selects
this mode. Configuring only one path rejects sandbox creation. If both paths
are empty, the existing Nydus `snapshotdir` rootfs behavior remains in effect.
Configuring both ext4 upper paths requires `shared_fs = "inline-virtio-fs"`;
other shared filesystem types (including `virtio-fs` and `virtio-fs-nydus`) are
rejected. This mode uses Dragonball's built-in Nydus lower only.

`ext4_upper_allow_copy` controls only the fallback after `FICLONE` returns
`EOPNOTSUPP`, `EXDEV`, `ENOTTY`, or `EINVAL`. Its default is `false`. Keep it
`false` to enforce reflink creation. The pause container selects the existing
Nydus rootfs and does not allocate a second upper.

VM template creation is rejected when this feature is enabled. The capacity
and inode limits of the template are shared by all containers in that Pod.

## Prepare the template and instance directory

Use an ext4 image stored on a reflink-capable host filesystem, such as XFS or
Btrfs. The guest ext4 filesystem is contained inside that file. Both paths
must be absolute. Strict reflink requires the template and `instances` to be
on the same host filesystem.

Replace the example runtime account with the account used by the deployment:

```bash
kata_runtime_user=kata
kata_runtime_group=kata

sudo install -d -o root -g "$kata_runtime_group" -m 0750   /var/lib/kata/ext4-upper /var/lib/kata/ext4-upper/templates
sudo install -d -o "$kata_runtime_user" -g "$kata_runtime_group" -m 0700   /var/lib/kata/ext4-upper/instances
sudo truncate -s 10G /var/lib/kata/ext4-upper/templates/base.ext4
sudo mkfs.ext4 -F /var/lib/kata/ext4-upper/templates/base.ext4
sudo fsck.ext4 -fn /var/lib/kata/ext4-upper/templates/base.ext4
sudo chown root:"$kata_runtime_group"   /var/lib/kata/ext4-upper/templates/base.ext4
sudo chmod 0440 /var/lib/kata/ext4-upper/templates/base.ext4

sudo cp --reflink=always   /var/lib/kata/ext4-upper/templates/base.ext4   /var/lib/kata/ext4-upper/instances/reflink-probe.ext4
sudo rm /var/lib/kata/ext4-upper/instances/reflink-probe.ext4
```

The runtime UID needs read permission on the template, search permission on
its parents, and ownership or write permission on `instances`. The code checks
for the ext4 superblock magic, requires a regular template, creates the
destination with `create_new`, and verifies its device and inode before final
cleanup. Keep the template immutable and out of the device attachment paths.

## Container and commit lifecycle

For sandbox ID `<sid>`, container ID `<cid>`, the relevant layout is:

```text
Host
  ext4_upper_dir/<sid>/ext4-upper/upper.ext4

Guest
  /run/kata-containers/shared/containers/rafs/<cid>/rootfs_lower
    (built-in Nydus RAFS lower)
  /run/kata-containers/shared/containers/passthrough/<sid>/pod-upper
    containers/<cid>/fs
    containers/<cid>/work
```

The runtime attaches the Pod's ext4 clone as a virtio-blk device after the VM
and agent are ready (cold-boot sandboxes only; the file is never shared through
virtio-fs or loop-mounted in the guest), then requests per-directory overlay
mounts in the agent. `RootFsResource` retains the shared block owner, while
Dragonball serves each container's built-in Nydus RAFS lower and the agent
mounts the overlay with its own `fs` and `work` directories. A pause container
keeps its existing Nydus rootfs.

Each container receives a temporary snapshot from the snapshotter, whose
upper is initially empty when committed through this rootfs. The image
committer needs a consistent source. Pause the workload with the
orchestrator, or stop the container and let its storage cleanup complete.
Stopping the task retains `containers/<cid>` for a stopped-container commit.

The commit consumer performs these operations:

1. Call `POST /runtime/container-upper` on the target shim socket with
   `{"containerId":"<cid>"}`. The endpoint creates an independent export session
   and streams that container's tar archive.
2. Prepare a temporary active snapshot with the same parent chain as the
   source snapshot and save its snapshotter-assigned `upperdir`.
3. Apply the archive to that upperdir through the diff service. It must
   preserve xattrs, hardlinks, symlinks, whiteouts and opaque directories.
   OverlayFS private metadata is rejected by the archive implementation.
4. Call the snapshotter diff service to create the image layer, then commit
   the temporary snapshot into the target image. Keep the source snapshot
   active so a second commit starts from the original container state.
5. Remove the temporary snapshot with the snapshotter lifecycle.

A direct export example is shown below. Initialize both IDs before sending
requests to the API.

```bash
shim_socket="/run/kata/${sandbox_id}/shim-monitor.sock"
printf '{"containerId":"%s"}' "$container_id" | sudo curl --fail --silent --show-error \
  --unix-socket "$shim_socket" -X POST -H 'Content-Type: application/json' \
  --data-binary @- -o upper.tar http://kata/runtime/container-upper
tar -tf upper.tar
```

The endpoint streams a session's tar data in bounded chunks. Completed and
canceled sessions both get a cleanup request from the server. A retry creates
a new session and a fresh archive.

Stopping a task preserves its retained upper for later commits. When the
container and its guest storage are removed, the lifecycle controller uses the
following explicit HTTP DELETE command to reclaim the retained CID. Invoke it
only after all required commits have finished.

```bash
printf '{"containerId":"%s"}' "$container_id" | sudo curl --fail --silent --show-error \
  --unix-socket "$shim_socket" -X DELETE -H 'Content-Type: application/json' \
  --data-binary @- http://kata/runtime/container-upper
```

This Unix-socket endpoint requires a root caller. `DELETE` removes only the
specified CID directory and its export cache. Repeated deletion of an already
removed CID is accepted. Sibling containers retain their directories and the
shared block device. A lifecycle controller must invoke this deletion
explicitly after the stopped or running container has been removed and all
desired commits are complete.

Pod teardown detaches the shared device and removes the host clone after
confirmed VMM cleanup. Attachment or detach failures with uncertain ownership
retain resources for retries or diagnosis. Do not manually unlink a disk with
unknown attachment state. Host-side reflink contents, stopped-container state
and deferred CID removals require an intact VM and shim for access.

## Validation

Run Linux builds and tests for the affected `resource`, `runtime-rs` and
`kata-agent` packages. For guest acceptance, use two business containers in
one Pod and check:

- exactly one host `upper.ext4` for that Pod and independent CID `fs/work`;
- writes, unlink/whiteout, opaque directories, symlinks and hardlinks;
- running and stopped container commits through the real snapshotter;
- a second commit of the same container with preserved source state;
- expected contents when launching each committed image;
- explicit CID deletion, idempotent retry and sibling-container survival;
- cleanup of the shared block and host clone after VM teardown.

Compile checks and unit tests cover the affected `resource`, `runtime-rs` and
`kata-agent` packages, including the Pod upper lifecycle, built-in Nydus lower
wiring and agent storage ownership. Guest acceptance with a real snapshotter
and reflink filesystem has not been recorded on this branch yet; run the
checklist above on Linux KVM before treating the feature as validated.
Ordinary unit tests skip the real reflink fixture unless
`KATA_UPPER_TEST_ROOT` and `KATA_UPPER_TEST_TEMPLATE` are explicitly
provisioned.
