//! Resolves a private Unix daemon socket beneath a trusted runtime directory or account home.

use std::{
	env, fs, io,
	os::unix::fs::{DirBuilderExt as _, MetadataExt as _},
	path::{Path, PathBuf},
};

use cotter_transport::Address;
use nix::unistd::{Uid, User};

/// Resolves the application socket under a verified account-owned directory.
pub(crate) fn address(app: &str, home_directory: Option<&str>) -> io::Result<Address> {
	validate_component(app)?;
	let fallback;
	let home_directory = match home_directory {
		Some(directory) => directory,
		None => {
			fallback = format!(".cotter-{app}");
			&fallback
		}
	};
	validate_component(home_directory)?;

	let uid = Uid::effective();
	if let Some(directory) =
		env::var_os("XDG_RUNTIME_DIR").and_then(|value| runtime_directory(Path::new(&value), uid))
	{
		return private_address(&directory.join(app), uid);
	}

	let account = User::from_uid(uid).map_err(io::Error::from)?.ok_or_else(|| {
		io::Error::new(
			io::ErrorKind::NotFound,
			format!("could not find the home directory for user {uid}"),
		)
	})?;
	home_address(&account.dir, uid, home_directory)
}

fn validate_component(component: &str) -> io::Result<()> {
	if matches!(component, "" | "." | "..") || component.contains(['/', '\\', '\0']) {
		return Err(io::Error::new(
			io::ErrorKind::InvalidInput,
			"endpoint directory names must be single path components",
		));
	}
	Ok(())
}

fn runtime_directory(directory: &Path, uid: Uid) -> Option<PathBuf> {
	let directory = trusted_directory(directory, uid).ok()?;
	is_private_directory(&fs::symlink_metadata(&directory).ok()?, uid).then_some(directory)
}

fn home_address(home: &Path, uid: Uid, home_directory: &str) -> io::Result<Address> {
	if !home.is_absolute() {
		return Err(io::Error::new(
			io::ErrorKind::InvalidInput,
			format!("the home directory for user {uid} must be an absolute path"),
		));
	}
	let home = trusted_directory(home, uid).map_err(|error| {
		io::Error::new(
			error.kind(),
			format!("could not inspect account home {}: {error}", home.display()),
		)
	})?;
	let metadata = fs::symlink_metadata(&home)?;
	if !metadata.is_dir() || metadata.uid() != uid.as_raw() || metadata.mode() & 0o222 != 0o200 {
		return Err(io::Error::new(
			io::ErrorKind::PermissionDenied,
			format!("{} must be a home directory owned and writable only by user {uid}", home.display()),
		));
	}

	private_address(&home.join(home_directory), uid)
}

fn trusted_directory(directory: &Path, uid: Uid) -> io::Result<PathBuf> {
	if !directory.is_absolute() {
		return Err(io::Error::new(io::ErrorKind::InvalidInput, "the directory must be absolute"));
	}
	let directory = directory.canonicalize()?;
	// Check from the root down. Under a sticky directory, other users cannot
	// replace an existing child owned by root or this account.
	let ancestors: Vec<_> = directory.ancestors().collect();
	for path in ancestors.into_iter().rev() {
		let metadata = fs::symlink_metadata(path)?;
		let trusted_owner = metadata.uid() == 0 || metadata.uid() == uid.as_raw();
		let shared = metadata.mode() & 0o022 != 0;
		let protected_children = path != directory && metadata.mode() & 0o1000 != 0;
		if !metadata.is_dir() || !trusted_owner || (shared && !protected_children) {
			return Err(io::Error::new(
				io::ErrorKind::PermissionDenied,
				format!("{} is not a trusted daemon directory", path.display()),
			));
		}
		#[cfg(target_os = "macos")]
		macos_acl::check(path)?;
	}
	Ok(directory)
}

fn private_address(directory: &Path, uid: Uid) -> io::Result<Address> {
	let socket = directory.join("daemon.sock");
	// Cotter passes the selected address to the daemon as a UTF-8 string.
	if socket.to_str().is_none() {
		return Err(io::Error::new(
			io::ErrorKind::InvalidInput,
			format!("the daemon socket path under {} must be valid UTF-8", directory.display()),
		));
	}
	let address = Address::unix_socket(socket).map_err(|error| {
		io::Error::new(
			io::ErrorKind::InvalidInput,
			format!("invalid daemon socket under {}: {error}", directory.display()),
		)
	})?;

	match fs::DirBuilder::new().mode(0o700).create(directory) {
		Ok(()) => {}
		Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
		Err(error) => return Err(error),
	}

	let metadata = fs::symlink_metadata(directory)?;
	if !is_private_directory(&metadata, uid) {
		return Err(io::Error::new(
			io::ErrorKind::PermissionDenied,
			format!(
				"{} must be a directory owned by user {uid} with permissions 0700",
				directory.display()
			),
		));
	}
	#[cfg(target_os = "macos")]
	macos_acl::check(directory)?;

	Ok(address)
}

fn is_private_directory(metadata: &fs::Metadata, uid: Uid) -> bool {
	metadata.is_dir() && metadata.uid() == uid.as_raw() && metadata.mode() & 0o777 == 0o700
}

#[cfg(target_os = "macos")]
mod macos_acl;

#[cfg(test)]
mod tests {
	use std::os::unix::fs::{PermissionsExt as _, symlink};

	use super::*;

	const HOME_RUNTIME_DIRECTORY: &str = ".example-runtime";

	#[test]
	fn endpoint_names_must_be_single_components() {
		for component in ["", ".", "..", "nested/name", "nested\\name"] {
			assert!(address(component, None).is_err(), "{component:?}");
			assert!(address("app", Some(component)).is_err(), "{component:?}");
		}
	}

	fn private_tempdir() -> io::Result<tempfile::TempDir> {
		tempfile::Builder::new().permissions(fs::Permissions::from_mode(0o700)).tempdir()
	}

	#[test]
	fn runtime_directory_requires_an_absolute_private_path() -> io::Result<()> {
		let scratch = private_tempdir()?;
		let uid = Uid::effective();
		assert!(runtime_directory(Path::new(""), uid).is_none());
		assert!(runtime_directory(Path::new("relative"), uid).is_none());
		assert_eq!(runtime_directory(scratch.path(), uid), Some(scratch.path().canonicalize()?));

		fs::set_permissions(scratch.path(), fs::Permissions::from_mode(0o755))?;
		assert!(runtime_directory(scratch.path(), uid).is_none());
		Ok(())
	}

	#[test]
	fn home_endpoint_uses_a_private_directory() -> io::Result<()> {
		let scratch = private_tempdir()?;
		let uid = Uid::effective();
		let directory = scratch.path().join(HOME_RUNTIME_DIRECTORY);
		let expected = Address::unix_socket(
			scratch.path().canonicalize()?.join(HOME_RUNTIME_DIRECTORY).join("daemon.sock"),
		)
		.unwrap();

		assert_eq!(home_address(scratch.path(), uid, HOME_RUNTIME_DIRECTORY)?, expected);
		assert_eq!(home_address(scratch.path(), uid, HOME_RUNTIME_DIRECTORY)?, expected);
		assert_eq!(fs::metadata(&directory)?.mode() & 0o777, 0o700);

		fs::set_permissions(&directory, fs::Permissions::from_mode(0o755))?;
		assert_eq!(
			home_address(scratch.path(), uid, HOME_RUNTIME_DIRECTORY).unwrap_err().kind(),
			io::ErrorKind::PermissionDenied
		);
		Ok(())
	}

	#[test]
	fn home_endpoint_rejects_a_symlink() -> io::Result<()> {
		let scratch = private_tempdir()?;
		let uid = Uid::effective();
		let target = scratch.path().join("target");
		fs::DirBuilder::new().mode(0o700).create(&target)?;
		symlink(&target, scratch.path().join(HOME_RUNTIME_DIRECTORY))?;

		assert_eq!(
			home_address(scratch.path(), uid, HOME_RUNTIME_DIRECTORY).unwrap_err().kind(),
			io::ErrorKind::PermissionDenied
		);
		Ok(())
	}

	#[test]
	fn private_endpoint_rejects_a_directory_owned_by_another_user() -> io::Result<()> {
		let scratch = tempfile::tempdir()?;
		let expected_uid = Uid::from_raw(Uid::effective().as_raw() + 1);
		let directory = scratch.path().join(HOME_RUNTIME_DIRECTORY);
		fs::DirBuilder::new().mode(0o700).create(&directory)?;

		assert_eq!(
			private_address(&directory, expected_uid).unwrap_err().kind(),
			io::ErrorKind::PermissionDenied
		);
		Ok(())
	}

	#[test]
	fn home_endpoint_rejects_a_home_writable_by_others() -> io::Result<()> {
		let scratch = tempfile::tempdir()?;
		let uid = Uid::effective();
		fs::set_permissions(scratch.path(), fs::Permissions::from_mode(0o770))?;

		assert_eq!(
			home_address(scratch.path(), uid, HOME_RUNTIME_DIRECTORY).unwrap_err().kind(),
			io::ErrorKind::PermissionDenied
		);
		assert!(!scratch.path().join(HOME_RUNTIME_DIRECTORY).exists());
		Ok(())
	}

	#[test]
	fn private_runtime_requires_a_trusted_directory_chain() -> io::Result<()> {
		let scratch = private_tempdir()?;
		let directory = scratch.path().join("runtime");
		fs::DirBuilder::new().mode(0o700).create(&directory)?;
		let uid = Uid::effective();
		assert!(runtime_directory(&directory, uid).is_some());
		fs::set_permissions(scratch.path(), fs::Permissions::from_mode(0o770))?;
		assert!(runtime_directory(&directory, uid).is_none());
		assert_eq!(
			home_address(&directory, uid, HOME_RUNTIME_DIRECTORY).unwrap_err().kind(),
			io::ErrorKind::PermissionDenied
		);
		fs::set_permissions(scratch.path(), fs::Permissions::from_mode(0o1770))?;
		assert!(runtime_directory(&directory, uid).is_some());
		Ok(())
	}

	#[cfg(target_os = "macos")]
	#[test]
	fn directory_mutation_acl_is_rejected() -> io::Result<()> {
		use std::process::Command;

		let scratch = private_tempdir()?;
		let uid = Uid::effective();
		assert!(runtime_directory(scratch.path(), uid).is_some());
		assert!(
			Command::new("chmod")
				.args(["+a", "everyone allow delete_child"])
				.arg(scratch.path())
				.status()?
				.success()
		);
		assert!(runtime_directory(scratch.path(), uid).is_none());
		Ok(())
	}
}
