//! Checks macOS ACLs that can grant directory access beyond the Unix mode bits.

use std::{ffi::CString, io, os::unix::ffi::OsStrExt as _, path::Path, ptr};

use nix::libc::{self, c_int, c_void};

// Darwin's sys/acl.h. The ACL, entries and permission sets are opaque.
const ACL_TYPE_EXTENDED: c_int = 0x100;
const ACL_EXTENDED_ALLOW: c_int = 1;
const ACL_FIRST_ENTRY: c_int = 0;
const ACL_NEXT_ENTRY: c_int = -1;
const MUTATING_PERMISSIONS: [c_int; 8] = [
	1 << 2,  // add file
	1 << 4,  // delete
	1 << 5,  // add subdirectory
	1 << 6,  // delete child
	1 << 8,  // write attributes
	1 << 10, // write extended attributes
	1 << 12, // change permissions
	1 << 13, // change owner
];

unsafe extern "C" {
	fn acl_get_file(path: *const libc::c_char, kind: c_int) -> *mut c_void;
	fn acl_free(acl: *mut c_void) -> c_int;
	fn acl_get_entry(acl: *mut c_void, entry_id: c_int, entry: *mut *mut c_void) -> c_int;
	fn acl_get_tag_type(entry: *mut c_void, tag: *mut c_int) -> c_int;
	fn acl_get_permset(entry: *mut c_void, permissions: *mut *mut c_void) -> c_int;
	fn acl_get_perm_np(permissions: *mut c_void, permission: c_int) -> c_int;
}

struct Acl(*mut c_void);

impl Drop for Acl {
	fn drop(&mut self) {
		// SAFETY: This is the ACL allocated by a successful acl_get_file call.
		unsafe { acl_free(self.0) };
	}
}

pub(super) fn check(path: &Path) -> io::Result<()> {
	let c_path = CString::new(path.as_os_str().as_bytes())?;
	// SAFETY: The path is nul-terminated and the requested ACL type is valid.
	let acl = unsafe { acl_get_file(c_path.as_ptr(), ACL_TYPE_EXTENDED) };
	if acl.is_null() {
		let error = io::Error::last_os_error();
		return match error.raw_os_error() {
			Some(libc::ENOENT | libc::ENOATTR | libc::ENOTSUP) => Ok(()),
			_ => Err(error),
		};
	}
	let acl = Acl(acl);
	let mut next = ACL_FIRST_ENTRY;
	loop {
		let mut entry = ptr::null_mut();
		// SAFETY: The entry is borrowed from the live ACL, and the output pointer is valid.
		if unsafe { acl_get_entry(acl.0, next, &mut entry) } != 0 {
			let error = io::Error::last_os_error();
			return if matches!(error.raw_os_error(), Some(libc::EINVAL | libc::ENOENT)) {
				Ok(())
			} else {
				Err(error)
			};
		}
		next = ACL_NEXT_ENTRY;
		let mut tag = 0;
		// SAFETY: The live ACL owns the entry and the tag output is valid.
		if unsafe { acl_get_tag_type(entry, &mut tag) } != 0 {
			return Err(io::Error::last_os_error());
		}
		if tag != ACL_EXTENDED_ALLOW {
			continue;
		}
		let mut permissions = ptr::null_mut();
		// SAFETY: The permission set is borrowed from the live ACL entry.
		if unsafe { acl_get_permset(entry, &mut permissions) } != 0 {
			return Err(io::Error::last_os_error());
		}
		for permission in MUTATING_PERMISSIONS {
			// SAFETY: `permissions` remains live and `permission` is a Darwin ACL constant.
			match unsafe { acl_get_perm_np(permissions, permission) } {
				0 => {}
				1 => {
					return Err(io::Error::new(
						io::ErrorKind::PermissionDenied,
						format!("{} has an ACL that grants directory modification", path.display()),
					));
				}
				_ => return Err(io::Error::last_os_error()),
			}
		}
	}
}
