//! Resolves a private Unix daemon socket beneath a trusted runtime directory or account home.

use std::{
	env, fs, io,
	os::unix::fs::MetadataExt as _,
	path::{Path, PathBuf},
};

use cotter_transport::{Address, AddressError};
use nix::unistd::Uid;

#[cfg(any(
	target_os = "linux",
	target_os = "android",
	target_os = "redox",
	target_vendor = "apple"
))]
use publish::create_private_directory;

#[cfg(any(
	target_os = "linux",
	target_os = "android",
	target_os = "redox",
	target_vendor = "apple"
))]
mod publish;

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
	let runtime = env::var_os("XDG_RUNTIME_DIR");
	resolve_address(app, runtime.as_deref().map(Path::new), uid, || {
		account_home_address(uid, home_directory)
	})
}

#[cfg(not(target_os = "redox"))]
fn account_home_address(uid: Uid, directory: &str) -> io::Result<Address> {
	let account = nix::unistd::User::from_uid(uid).map_err(io::Error::from)?.ok_or_else(|| {
		io::Error::new(
			io::ErrorKind::NotFound,
			format!("could not find the home directory for user {uid}"),
		)
	})?;
	home_address(&account.dir, uid, directory)
}

#[cfg(target_os = "redox")]
fn account_home_address(_uid: Uid, _directory: &str) -> io::Result<Address> {
	Err(io::Error::new(
		io::ErrorKind::Unsupported,
		"Redox requires a usable XDG_RUNTIME_DIR or an explicit Unix socket address",
	))
}

fn resolve_address(
	app: &str,
	runtime: Option<&Path>,
	uid: Uid,
	home: impl FnOnce() -> io::Result<Address>,
) -> io::Result<Address> {
	if let Some(directory) = runtime.and_then(|directory| runtime_directory(directory, uid)) {
		match private_address(&directory.join(app), uid) {
			Err(error)
				if matches!(
					error.get_ref().and_then(|cause| cause.downcast_ref::<AddressError>()),
					Some(AddressError::TooLong { .. })
				) => {}
			result => return result,
		}
	}
	home()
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

#[cfg(any(not(target_os = "redox"), test))]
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
	if !metadata.is_dir() || metadata.uid() != uid.as_raw() || metadata.mode() & 0o022 != 0 {
		return Err(io::Error::new(
			io::ErrorKind::PermissionDenied,
			format!(
				"{} must be a home directory owned by user {uid} and protected from writes by others",
				home.display()
			),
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
		macos_acl::check(path, metadata.uid(), false)?;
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
	let address = Address::unix_socket(socket)
		.map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;

	let metadata = match fs::symlink_metadata(directory) {
		Ok(metadata) => metadata,
		Err(error) if error.kind() == io::ErrorKind::NotFound => {
			create_private_directory(directory, uid)?;
			fs::symlink_metadata(directory)?
		}
		Err(error) => return Err(error),
	};
	verify_private_directory(directory, &metadata, uid)?;
	Ok(address)
}

fn verify_private_directory(directory: &Path, metadata: &fs::Metadata, uid: Uid) -> io::Result<()> {
	if !is_private_directory(metadata, uid) {
		return Err(io::Error::new(
			io::ErrorKind::PermissionDenied,
			format!(
				"{} must be a directory owned by user {uid} with permissions 0700",
				directory.display()
			),
		));
	}
	#[cfg(target_os = "macos")]
	macos_acl::check(directory, metadata.uid(), true)?;

	Ok(())
}

#[cfg(not(any(
	target_os = "linux",
	target_os = "android",
	target_os = "redox",
	target_vendor = "apple"
)))]
fn create_private_directory(directory: &Path, _uid: Uid) -> io::Result<()> {
	Err(unsupported_creation(directory))
}

fn unsupported_creation(directory: &Path) -> io::Error {
	io::Error::new(
		io::ErrorKind::Unsupported,
		format!(
			"cannot create {}: atomic directory publication without replacement is unsupported",
			directory.display()
		),
	)
}

fn is_private_directory(metadata: &fs::Metadata, uid: Uid) -> bool {
	metadata.is_dir() && metadata.uid() == uid.as_raw() && metadata.mode() & 0o777 == 0o700
}

#[cfg(target_os = "macos")]
mod macos_acl;

#[cfg(test)]
mod tests {
	use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _, symlink};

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

	fn fixture_runtime_endpoint() -> io::Result<(tempfile::TempDir, Address)> {
		// Keep the canonical path short enough for a Unix socket.
		let runtime = tempfile::tempdir_in("/tmp")?;
		fs::set_permissions(runtime.path(), fs::Permissions::from_mode(0o700))?;
		let directory = runtime.path().join("app");
		fs::DirBuilder::new().mode(0o700).create(&directory)?;
		fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))?;
		let address = resolve_address("app", Some(runtime.path()), Uid::effective(), || {
			panic!("the fixture runtime directory should be usable")
		})?;
		Ok((runtime, address))
	}

	#[test]
	fn the_default_address_is_usable() -> io::Result<()> {
		let (runtime, address) = fixture_runtime_endpoint()?;
		let expected = Address::unix_socket(runtime.path().canonicalize()?.join("app/daemon.sock"))
			.expect("valid fixture socket path");
		assert_eq!(address, expected);
		Ok(())
	}

	#[test]
	fn the_private_directory_keeps_other_users_out() -> io::Result<()> {
		let (_runtime, address) = fixture_runtime_endpoint()?;
		let Address::UnixSocket(path) = &address else {
			panic!("a Unix socket address was expected");
		};
		let directory = path.as_path().parent().expect("socket directory");
		assert_eq!(fs::metadata(directory)?.mode() & 0o777, 0o700);
		let _listener = crate::bind(&address)?;
		assert_eq!(fs::metadata(path.as_path())?.mode() & 0o777, 0o600);
		Ok(())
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

	#[cfg(target_os = "redox")]
	#[test]
	fn redox_resolves_a_runtime_endpoint_without_an_account_home_lookup() -> io::Result<()> {
		let runtime =
			tempfile::Builder::new().permissions(fs::Permissions::from_mode(0o700)).tempdir_in("/tmp")?;
		let directory = runtime.path().join("app");
		fs::DirBuilder::new().mode(0o700).create(&directory)?;
		let uid = Uid::effective();
		let home = || account_home_address(uid, HOME_RUNTIME_DIRECTORY);

		let address = resolve_address("app", Some(runtime.path()), uid, home)?;
		assert_eq!(
			address,
			Address::unix_socket(directory.canonicalize()?.join("daemon.sock")).unwrap()
		);
		let error = resolve_address("app", None, uid, home).unwrap_err();
		assert_eq!(error.kind(), io::ErrorKind::Unsupported);
		Ok(())
	}

	#[test]
	fn canonical_runtime_path_that_is_too_long_falls_back_to_home() -> io::Result<()> {
		let scratch = tempfile::tempdir_in("/tmp")?;
		let runtime = scratch.path().join("r".repeat(128));
		fs::DirBuilder::new().mode(0o700).create(&runtime)?;
		let alias = scratch.path().join("runtime");
		symlink(&runtime, &alias)?;
		fs::DirBuilder::new().mode(0o700).create(scratch.path().join(HOME_RUNTIME_DIRECTORY))?;
		let uid = Uid::effective();
		assert!(Address::unix_socket(alias.join("app/daemon.sock")).is_ok());
		let canonical = runtime_directory(&alias, uid).expect("trusted runtime directory");
		assert!(matches!(
			Address::unix_socket(canonical.join("app/daemon.sock")),
			Err(AddressError::TooLong { .. })
		));
		let resolved = resolve_address("app", Some(&alias), uid, || {
			home_address(scratch.path(), uid, HOME_RUNTIME_DIRECTORY)
		})?;
		let expected = Address::unix_socket(
			scratch.path().canonicalize()?.join(HOME_RUNTIME_DIRECTORY).join("daemon.sock"),
		)
		.unwrap();
		assert_eq!(resolved, expected);
		assert!(!runtime.join("app").exists());
		Ok(())
	}

	#[test]
	fn unusable_endpoint_under_a_trusted_runtime_directory_is_rejected() -> io::Result<()> {
		let runtime =
			tempfile::Builder::new().permissions(fs::Permissions::from_mode(0o700)).tempdir_in("/tmp")?;
		let directory = runtime.path().join("app");
		fs::create_dir(&directory)?;
		fs::set_permissions(&directory, fs::Permissions::from_mode(0o600))?;
		let uid = Uid::effective();
		assert!(runtime_directory(runtime.path(), uid).is_some());
		let error = resolve_address("app", Some(runtime.path()), uid, || {
			panic!("permission failures must not select the home endpoint")
		})
		.unwrap_err();
		assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
		assert_eq!(fs::metadata(&directory)?.mode() & 0o777, 0o600);
		Ok(())
	}

	#[test]
	#[cfg(not(any(
		target_os = "linux",
		target_os = "android",
		target_os = "redox",
		target_vendor = "apple"
	)))]
	fn missing_endpoint_reports_unsupported_without_creating_a_directory() -> io::Result<()> {
		let home = private_tempdir()?;
		let error = home_address(home.path(), Uid::effective(), HOME_RUNTIME_DIRECTORY).unwrap_err();
		assert_eq!(error.kind(), io::ErrorKind::Unsupported);
		assert!(!home.path().join(HOME_RUNTIME_DIRECTORY).exists());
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

		fs::DirBuilder::new().mode(0o700).create(&directory)?;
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
	fn precreated_home_endpoint_is_usable_under_a_read_only_home() -> io::Result<()> {
		let home = tempfile::tempdir_in("/tmp")?;
		let directory = home.path().join(HOME_RUNTIME_DIRECTORY);
		fs::DirBuilder::new().mode(0o700).create(&directory)?;
		fs::set_permissions(home.path(), fs::Permissions::from_mode(0o555))?;
		let result =
			home_address(home.path(), Uid::effective(), HOME_RUNTIME_DIRECTORY).and_then(|address| {
				let _listener = crate::bind(&address)?;
				Ok(address)
			});
		fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700))?;

		let expected = Address::unix_socket(directory.canonicalize()?.join("daemon.sock"))
			.expect("valid fixture socket path");
		assert_eq!(result?, expected);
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
		fs::DirBuilder::new().mode(0o700).create(scratch.path().join(HOME_RUNTIME_DIRECTORY))?;
		fs::set_permissions(scratch.path(), fs::Permissions::from_mode(0o770))?;

		assert_eq!(
			home_address(scratch.path(), uid, HOME_RUNTIME_DIRECTORY).unwrap_err().kind(),
			io::ErrorKind::PermissionDenied
		);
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
	fn owner_only_acl_grants_are_allowed() -> io::Result<()> {
		use std::process::Command;

		let (runtime, expected) = fixture_runtime_endpoint()?;
		let uid = Uid::effective();
		let owner = nix::unistd::User::from_uid(uid)?.expect("current account").name;
		for (path, permission) in
			[(runtime.path().to_path_buf(), "delete_child"), (runtime.path().join("app"), "search")]
		{
			let entry = format!("user:{owner} allow {permission}");
			let status = Command::new("chmod").args(["+a", &entry]).arg(&path).status()?;
			assert!(status.success(), "could not grant {permission} on {}", path.display());
		}
		let address = resolve_address("app", Some(runtime.path()), uid, || {
			panic!("the owner-only runtime directory should be usable")
		})?;
		assert_eq!(address, expected);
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

	#[cfg(target_os = "macos")]
	#[test]
	fn private_endpoint_rejects_an_inherited_search_grant() -> io::Result<()> {
		let home = tempfile::tempdir_in("/tmp")?;
		fs::set_permissions(home.path(), fs::Permissions::from_mode(0o711))?;
		assert!(
			std::process::Command::new("chmod")
				.args(["+a", "everyone allow search,directory_inherit"])
				.arg(home.path())
				.status()?
				.success()
		);
		let error = home_address(home.path(), Uid::effective(), HOME_RUNTIME_DIRECTORY).unwrap_err();
		assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
		assert!(error.to_string().contains("directory traversal"), "{error}");
		assert!(home.path().read_dir()?.next().is_none());
		Ok(())
	}
}
