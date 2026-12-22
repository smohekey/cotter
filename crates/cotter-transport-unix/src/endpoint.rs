//! Resolves a private Unix daemon socket beneath a trusted runtime directory or account home.

use std::{
	env, fs, io,
	os::unix::fs::MetadataExt as _,
	path::{Path, PathBuf},
};
#[cfg(any(not(target_os = "redox"), test))]
use std::{ffi::OsStr, os::unix::ffi::OsStrExt as _};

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

const RUNTIME_SOCKET: &str = "daemon.sock";

/// Whether discovery may create a missing private endpoint directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum EndpointMode {
	/// Prepare a directory for a possible daemon launch.
	Create,
	/// Inspect existing directories only.
	LookupOnly,
}

/// The result of checking the runtime endpoint without looking up the account home.
#[derive(Debug, PartialEq, Eq)]
pub enum RuntimeEndpoint {
	/// The verified socket address to dial first.
	Candidate(Address),
	/// The runtime endpoint is unavailable and home discovery should run.
	UseHome,
	/// The writable runtime directory takes precedence, but its endpoint is absent.
	Absent,
}

/// Resolves the application socket under a verified account-owned directory.
pub(crate) fn address(app: &str, home_directory: Option<&str>) -> io::Result<Address> {
	let uid = Uid::effective();
	let runtime = env::var_os("XDG_RUNTIME_DIR");
	resolve_address(app, runtime.as_deref().map(Path::new), uid, home_directory, |directory| {
		account_home_address(uid, directory, EndpointMode::Create)
			.map(|address| address.expect("creation resolves an address or returns an error"))
	})
}

/// Checks the runtime endpoint without consulting the account home.
pub fn runtime_application_address(app: &str, mode: EndpointMode) -> io::Result<RuntimeEndpoint> {
	let runtime = env::var_os("XDG_RUNTIME_DIR");
	resolve_runtime_address(app, runtime.as_deref().map(Path::new), Uid::effective(), mode)
}

/// Resolves the account-home endpoint without consulting the runtime directory.
pub fn home_application_address(
	app: &str,
	home_directory: Option<&str>,
	mode: EndpointMode,
) -> io::Result<Option<Address>> {
	validate_component(app)?;
	let uid = Uid::effective();
	resolve_home_address(app, home_directory, |directory| account_home_address(uid, directory, mode))
}

/// Looks up the home endpoint only for the verified runtime address on a read-only mount.
pub fn read_only_runtime_home_address(
	app: &str,
	home_directory: Option<&str>,
	absent: &Address,
) -> io::Result<Option<Address>> {
	if runtime_allows_home_fallback(app, absent)? {
		home_application_address(app, home_directory, EndpointMode::Create)
	} else {
		Ok(None)
	}
}

/// Checks whether an absent runtime socket should fall back to the account home.
pub fn runtime_allows_home_fallback(app: &str, absent: &Address) -> io::Result<bool> {
	let runtime = env::var_os("XDG_RUNTIME_DIR");
	allows_home_after_absence(
		app,
		runtime.as_deref().map(Path::new),
		Uid::effective(),
		absent,
		is_read_only_mount,
	)
}

fn allows_home_after_absence(
	app: &str,
	runtime: Option<&Path>,
	uid: Uid,
	absent: &Address,
	is_read_only: impl FnOnce(&Path) -> io::Result<bool>,
) -> io::Result<bool> {
	validate_component(app)?;
	let Address::UnixSocket(path) = absent else {
		return Ok(false);
	};
	let Some(runtime) = runtime.and_then(|path| runtime_directory(path, uid)) else {
		return Ok(false);
	};
	let directory = runtime.join(app);
	if path.as_path() != directory.join(RUNTIME_SOCKET) {
		return Ok(false);
	}
	let metadata = match fs::symlink_metadata(&directory) {
		Ok(metadata) => metadata,
		Err(error) if error.kind() == io::ErrorKind::NotFound => return is_read_only(&runtime),
		Err(error) => return Err(error),
	};
	verify_private_directory(&directory, &metadata, uid)?;
	is_read_only(&directory)
}

#[cfg(not(any(
	target_os = "espidf",
	target_os = "haiku",
	target_os = "horizon",
	target_os = "redox",
	target_os = "vita"
)))]
fn is_read_only_mount(directory: &Path) -> io::Result<bool> {
	use rustix::fs::{StatVfsMountFlags, statvfs};

	Ok(statvfs(directory)?.f_flag.contains(StatVfsMountFlags::RDONLY))
}

#[cfg(any(
	target_os = "espidf",
	target_os = "haiku",
	target_os = "horizon",
	target_os = "redox",
	target_os = "vita"
))]
fn is_read_only_mount(_directory: &Path) -> io::Result<bool> {
	Ok(false)
}

#[cfg(not(target_os = "redox"))]
fn account_home_address(
	uid: Uid,
	directory: &str,
	mode: EndpointMode,
) -> io::Result<Option<Address>> {
	let account = nix::unistd::User::from_uid(uid).map_err(io::Error::from)?.ok_or_else(|| {
		io::Error::new(
			io::ErrorKind::NotFound,
			format!("could not find the home directory for user {uid}"),
		)
	})?;
	let hostname = nix::unistd::gethostname().map_err(|error| {
		let error = io::Error::from(error);
		io::Error::new(error.kind(), format!("could not read the system hostname: {error}"))
	})?;
	home_address(&account.dir, uid, directory, &hostname, mode)
}

#[cfg(target_os = "redox")]
fn account_home_address(
	_uid: Uid,
	_directory: &str,
	_mode: EndpointMode,
) -> io::Result<Option<Address>> {
	Err(io::Error::new(
		io::ErrorKind::Unsupported,
		"Redox requires a usable XDG_RUNTIME_DIR or an explicit Unix socket address",
	))
}

fn resolve_address(
	app: &str,
	runtime: Option<&Path>,
	uid: Uid,
	home_directory: Option<&str>,
	home: impl FnOnce(&str) -> io::Result<Address>,
) -> io::Result<Address> {
	match resolve_runtime_address(app, runtime, uid, EndpointMode::Create)? {
		RuntimeEndpoint::Candidate(address) => Ok(address),
		RuntimeEndpoint::UseHome => resolve_home_address(app, home_directory, home),
		RuntimeEndpoint::Absent => unreachable!("create mode handles a missing directory"),
	}
}

fn resolve_runtime_address(
	app: &str,
	runtime: Option<&Path>,
	uid: Uid,
	mode: EndpointMode,
) -> io::Result<RuntimeEndpoint> {
	resolve_runtime_with(
		app,
		runtime,
		uid,
		mode,
		|directory, mode| private_address(directory, RUNTIME_SOCKET, uid, mode),
		is_read_only_mount,
	)
}

fn resolve_runtime_with(
	app: &str,
	runtime: Option<&Path>,
	uid: Uid,
	mode: EndpointMode,
	mut runtime_address: impl FnMut(&Path, EndpointMode) -> io::Result<Option<Address>>,
	is_read_only: impl FnOnce(&Path) -> io::Result<bool>,
) -> io::Result<RuntimeEndpoint> {
	validate_component(app)?;
	// The canonical path must be representable in the daemon's UTF-8 launch marker.
	let Some(directory) = runtime
		.and_then(|directory| runtime_directory(directory, uid))
		.filter(|directory| directory.to_str().is_some())
	else {
		return Ok(RuntimeEndpoint::UseHome);
	};
	let endpoint = directory.join(app);
	let address = match runtime_address(&endpoint, EndpointMode::LookupOnly) {
		Ok(None) if is_read_only(&directory)? => return Ok(RuntimeEndpoint::UseHome),
		Ok(None) if mode == EndpointMode::Create => runtime_address(&endpoint, mode),
		result => result,
	};
	match address {
		Ok(Some(address)) => Ok(RuntimeEndpoint::Candidate(address)),
		Ok(None) => Ok(RuntimeEndpoint::Absent),
		Err(error)
			if error.kind() == io::ErrorKind::ReadOnlyFilesystem
				|| matches!(
					error.get_ref().and_then(|cause| cause.downcast_ref::<AddressError>()),
					Some(AddressError::TooLong { .. })
				) =>
		{
			Ok(RuntimeEndpoint::UseHome)
		}
		Err(error) => Err(error),
	}
}

fn resolve_home_address<T>(
	app: &str,
	home_directory: Option<&str>,
	home: impl FnOnce(&str) -> io::Result<T>,
) -> io::Result<T> {
	let fallback;
	let directory = match home_directory {
		Some(directory) => directory,
		None => {
			fallback = format!(".cotter-{app}");
			&fallback
		}
	};
	validate_component(directory)?;
	home(directory)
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
fn home_address(
	home: &Path,
	uid: Uid,
	home_directory: &str,
	hostname: &OsStr,
	mode: EndpointMode,
) -> io::Result<Option<Address>> {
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

	private_address(&home.join(home_directory), &home_socket_name(hostname)?, uid, mode)
}

#[cfg(any(not(target_os = "redox"), test))]
fn home_socket_name(hostname: &OsStr) -> io::Result<String> {
	if hostname.is_empty() {
		return Err(io::Error::new(io::ErrorKind::InvalidInput, "the system hostname is empty"));
	}

	// Use a stable FNV-1a hash. Eleven base32 digits keep the old "daemon.sock" path budget.
	const BASE32: &[u8; 32] = b"0123456789abcdefghijklmnopqrstuv";
	let mut hash = 0xcbf29ce484222325u64;
	for &byte in hostname.as_bytes() {
		hash ^= u64::from(byte);
		hash = hash.wrapping_mul(0x100000001b3);
	}
	let mut name = String::with_capacity(11);
	for digit in (0..11).rev() {
		name.push(char::from(BASE32[((hash >> (digit * 5)) & 31) as usize]));
	}
	Ok(name)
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

fn private_address(
	directory: &Path,
	socket_name: &str,
	uid: Uid,
	mode: EndpointMode,
) -> io::Result<Option<Address>> {
	let socket = directory.join(socket_name);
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
			if mode == EndpointMode::LookupOnly {
				return Ok(None);
			}
			create_private_directory(directory, uid)?;
			fs::symlink_metadata(directory)?
		}
		Err(error) => return Err(error),
	};
	verify_private_directory(directory, &metadata, uid)?;
	Ok(Some(address))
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
	const FIXTURE_HOST: &str = "fixture-host";
	const FIXTURE_HOME_SOCKET: &str = "7558vj328fn";

	fn fixture_home_address(home: &Path, uid: Uid, directory: &str) -> io::Result<Address> {
		home_address(home, uid, directory, OsStr::new(FIXTURE_HOST), EndpointMode::Create)
			.map(Option::unwrap)
	}

	#[test]
	fn endpoint_names_must_be_single_components() {
		for component in ["", ".", "..", "nested/name", "nested\\name"] {
			assert!(address(component, None).is_err(), "{component:?}");
			let error = resolve_address("app", None, Uid::effective(), Some(component), |_| {
				panic!("invalid home overrides must fail before the account lookup")
			})
			.unwrap_err();
			assert_eq!(error.kind(), io::ErrorKind::InvalidInput, "{component:?}");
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
		let address = resolve_address("app", Some(runtime.path()), Uid::effective(), None, |_| {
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
	fn a_usable_runtime_endpoint_ignores_an_invalid_home_override() -> io::Result<()> {
		let (runtime, expected) = fixture_runtime_endpoint()?;
		let address =
			resolve_address("app", Some(runtime.path()), Uid::effective(), Some("../invalid"), |_| {
				panic!("a usable runtime endpoint must bypass the home lookup")
			})?;
		assert_eq!(address, expected);
		Ok(())
	}

	#[test]
	fn a_missing_runtime_endpoint_checks_the_mount_before_creation() -> io::Result<()> {
		let runtime = tempfile::tempdir_in("/tmp")?;
		fs::set_permissions(runtime.path(), fs::Permissions::from_mode(0o700))?;
		let home = tempfile::tempdir_in("/tmp")?;
		let home_directory = home.path().join(HOME_RUNTIME_DIRECTORY);
		fs::create_dir(&home_directory)?;
		fs::set_permissions(&home_directory, fs::Permissions::from_mode(0o700))?;
		let uid = Uid::effective();
		let runtime_path = runtime.path().canonicalize()?;
		let missing_endpoint = runtime_path.join("app");

		for (read_only, create_error) in [
			(true, io::ErrorKind::Unsupported),
			(false, io::ErrorKind::Unsupported),
			(false, io::ErrorKind::ReadOnlyFilesystem),
		] {
			let mut creation_attempted = false;
			let decision = resolve_runtime_with(
				"app",
				Some(runtime.path()),
				uid,
				EndpointMode::Create,
				|directory, mode| {
					assert_eq!(directory, missing_endpoint);
					if mode == EndpointMode::Create {
						creation_attempted = true;
						return Err(io::Error::new(create_error, "could not create the fixture directory"));
					}
					private_address(directory, RUNTIME_SOCKET, uid, mode)
				},
				|directory| {
					assert_eq!(directory, runtime_path);
					Ok(read_only)
				},
			);
			assert_eq!(creation_attempted, !read_only);
			if read_only || create_error == io::ErrorKind::ReadOnlyFilesystem {
				assert_eq!(decision?, RuntimeEndpoint::UseHome);
				let address = resolve_home_address("app", Some(HOME_RUNTIME_DIRECTORY), |directory| {
					fixture_home_address(home.path(), uid, directory)
				})?;
				let expected = home_directory.canonicalize()?.join(FIXTURE_HOME_SOCKET);
				assert_eq!(address, Address::unix_socket(expected).unwrap());
			} else {
				assert_eq!(decision.unwrap_err().kind(), io::ErrorKind::Unsupported);
			}
			assert!(!missing_endpoint.exists());
		}
		Ok(())
	}

	#[test]
	fn a_precreated_runtime_endpoint_falls_back_after_absence_only_on_a_read_only_mount()
	-> io::Result<()> {
		let (runtime, runtime_address) = fixture_runtime_endpoint()?;
		let directory = runtime.path().canonicalize()?.join("app");
		let home = Address::unix_socket("/fixture-home.sock").unwrap();
		let uid = Uid::effective();
		for read_only in [false, true] {
			let fallback =
				allows_home_after_absence("app", Some(runtime.path()), uid, &runtime_address, |path| {
					assert_eq!(path, directory);
					Ok(read_only)
				})?;
			assert_eq!(fallback, read_only);
		}
		assert!(!allows_home_after_absence("app", Some(runtime.path()), uid, &home, |_| panic!(
			"an absent home endpoint is outside the runtime directory"
		),)?);
		fs::set_permissions(&directory, fs::Permissions::from_mode(0o755))?;
		let error =
			allows_home_after_absence("app", Some(runtime.path()), uid, &runtime_address, |_| {
				panic!("validate the application directory before checking its mount")
			})
			.unwrap_err();
		assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
		Ok(())
	}

	#[test]
	fn lookup_only_leaves_missing_runtime_and_home_directories_absent() -> io::Result<()> {
		let runtime = private_tempdir()?;
		let home = private_tempdir()?;
		let uid = Uid::effective();
		let runtime_path = runtime.path().canonicalize()?;
		for (read_only, expected) in
			[(false, RuntimeEndpoint::Absent), (true, RuntimeEndpoint::UseHome)]
		{
			let decision = resolve_runtime_with(
				"app",
				Some(runtime.path()),
				uid,
				EndpointMode::LookupOnly,
				|directory, mode| {
					assert_eq!(mode, EndpointMode::LookupOnly);
					private_address(directory, RUNTIME_SOCKET, uid, mode)
				},
				|path| {
					assert_eq!(path, runtime_path);
					Ok(read_only)
				},
			)?;
			assert_eq!(decision, expected);
			assert!(!runtime_path.join("app").exists());
		}

		fs::set_permissions(home.path(), fs::Permissions::from_mode(0o555))?;
		let result = home_address(
			home.path(),
			uid,
			HOME_RUNTIME_DIRECTORY,
			OsStr::new(FIXTURE_HOST),
			EndpointMode::LookupOnly,
		);
		fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700))?;
		assert_eq!(result?, None);
		assert!(home.path().read_dir()?.next().is_none());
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
		let home = |directory: &str| {
			account_home_address(uid, directory, EndpointMode::Create).map(Option::unwrap)
		};

		let address =
			resolve_address("app", Some(runtime.path()), uid, Some(HOME_RUNTIME_DIRECTORY), home)?;
		assert_eq!(
			address,
			Address::unix_socket(directory.canonicalize()?.join("daemon.sock")).unwrap()
		);
		let error = resolve_address("app", None, uid, Some(HOME_RUNTIME_DIRECTORY), home).unwrap_err();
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
		let resolved =
			resolve_address("app", Some(&alias), uid, Some(HOME_RUNTIME_DIRECTORY), |directory| {
				fixture_home_address(scratch.path(), uid, directory)
			})?;
		let expected = Address::unix_socket(
			scratch.path().canonicalize()?.join(HOME_RUNTIME_DIRECTORY).join(FIXTURE_HOME_SOCKET),
		)
		.unwrap();
		assert_eq!(resolved, expected);
		assert!(!runtime.join("app").exists());
		Ok(())
	}

	#[test]
	fn canonical_runtime_path_that_is_not_utf8_falls_back_to_home() -> io::Result<()> {
		let scratch = tempfile::tempdir_in("/tmp")?;
		let runtime = scratch.path().join(OsStr::from_bytes(b"runtime\xff"));
		match fs::DirBuilder::new().mode(0o700).create(&runtime) {
			// Some filesystems cannot create a filename with these bytes.
			Err(error) if error.raw_os_error() == Some(nix::errno::Errno::EILSEQ as i32) => {
				return Ok(());
			}
			result => result?,
		}
		let alias = scratch.path().join("runtime");
		symlink(&runtime, &alias)?;
		fs::DirBuilder::new().mode(0o700).create(scratch.path().join(HOME_RUNTIME_DIRECTORY))?;
		let uid = Uid::effective();
		assert!(alias.to_str().is_some());
		let canonical = runtime_directory(&alias, uid).expect("trusted runtime directory");
		assert!(canonical.to_str().is_none());
		assert!(Address::unix_socket(canonical.join("app/daemon.sock")).is_ok());

		let resolved =
			resolve_address("app", Some(&alias), uid, Some(HOME_RUNTIME_DIRECTORY), |directory| {
				fixture_home_address(scratch.path(), uid, directory)
			})?;
		let expected = Address::unix_socket(
			scratch.path().canonicalize()?.join(HOME_RUNTIME_DIRECTORY).join(FIXTURE_HOME_SOCKET),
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
		let error = resolve_address("app", Some(runtime.path()), uid, None, |_| {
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
		let error =
			fixture_home_address(home.path(), Uid::effective(), HOME_RUNTIME_DIRECTORY).unwrap_err();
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
			scratch.path().canonicalize()?.join(HOME_RUNTIME_DIRECTORY).join(FIXTURE_HOME_SOCKET),
		)
		.unwrap();

		fs::DirBuilder::new().mode(0o700).create(&directory)?;
		assert_eq!(fixture_home_address(scratch.path(), uid, HOME_RUNTIME_DIRECTORY)?, expected);
		assert_eq!(fixture_home_address(scratch.path(), uid, HOME_RUNTIME_DIRECTORY)?, expected);
		assert_eq!(fs::metadata(&directory)?.mode() & 0o777, 0o700);

		fs::set_permissions(&directory, fs::Permissions::from_mode(0o755))?;
		assert_eq!(
			fixture_home_address(scratch.path(), uid, HOME_RUNTIME_DIRECTORY).unwrap_err().kind(),
			io::ErrorKind::PermissionDenied
		);
		Ok(())
	}

	#[test]
	fn hosts_sharing_a_home_can_claim_separate_endpoints() -> io::Result<()> {
		let home = tempfile::tempdir_in("/tmp")?;
		let directory = home.path().join(".cotter-shared");
		fs::DirBuilder::new().mode(0o700).create(&directory)?;
		let uid = Uid::effective();
		let resolve_for = |hostname: &str| {
			resolve_address("shared", None, uid, None, |directory| {
				home_address(home.path(), uid, directory, OsStr::new(hostname), EndpointMode::Create)
					.map(Option::unwrap)
			})
		};
		let first = resolve_for("host-a")?;
		let second = resolve_for("host-b")?;
		assert_eq!(resolve_for("host-a")?, first);

		let first_path = crate::socket_path(&first)?.as_path();
		let second_path = crate::socket_path(&second)?.as_path();
		let directory = directory.canonicalize()?;
		assert_eq!(first_path.parent(), Some(directory.as_path()));
		assert_eq!(second_path.parent(), Some(directory.as_path()));
		assert_ne!(first_path, second_path);
		assert_ne!(first_path.with_extension("log"), second_path.with_extension("log"));

		let _first_listener = crate::bind(&first)?;
		let _second_listener = crate::bind(&second)?;
		let first_lock = first_path.with_extension("lock");
		let second_lock = second_path.with_extension("lock");
		assert_ne!(first_lock, second_lock);
		assert!(first_lock.is_file());
		assert!(second_lock.is_file());
		let same_host = resolve_for("host-a")?;
		let error = crate::bind(&same_host).err().expect("the same host already holds its lock");
		assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
		Ok(())
	}

	#[test]
	fn home_socket_names_are_stable_and_fit_the_previous_path_budget() -> io::Result<()> {
		let long_hostname = "h".repeat(255);
		for (hostname, expected) in [
			(OsStr::new(FIXTURE_HOST), FIXTURE_HOME_SOCKET),
			(OsStr::new(&long_hostname), "rjeabrrphtf"),
			(OsStr::from_bytes(b"host-\xff"), "v19ehb1k5dr"),
		] {
			let name = home_socket_name(hostname)?;
			assert_eq!(name, expected);
			assert_eq!(name.len(), "daemon.sock".len());
		}
		assert_eq!(home_socket_name(OsStr::new("")).unwrap_err().kind(), io::ErrorKind::InvalidInput);
		Ok(())
	}

	#[test]
	fn precreated_home_endpoint_is_usable_under_a_read_only_home() -> io::Result<()> {
		let home = tempfile::tempdir_in("/tmp")?;
		let directory = home.path().join(HOME_RUNTIME_DIRECTORY);
		fs::DirBuilder::new().mode(0o700).create(&directory)?;
		fs::set_permissions(home.path(), fs::Permissions::from_mode(0o555))?;
		let result = fixture_home_address(home.path(), Uid::effective(), HOME_RUNTIME_DIRECTORY)
			.and_then(|address| {
				let _listener = crate::bind(&address)?;
				Ok(address)
			});
		fs::set_permissions(home.path(), fs::Permissions::from_mode(0o700))?;

		let expected = Address::unix_socket(directory.canonicalize()?.join(FIXTURE_HOME_SOCKET))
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
			fixture_home_address(scratch.path(), uid, HOME_RUNTIME_DIRECTORY).unwrap_err().kind(),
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
			private_address(&directory, RUNTIME_SOCKET, expected_uid, EndpointMode::Create)
				.unwrap_err()
				.kind(),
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
			fixture_home_address(scratch.path(), uid, HOME_RUNTIME_DIRECTORY).unwrap_err().kind(),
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
			fixture_home_address(&directory, uid, HOME_RUNTIME_DIRECTORY).unwrap_err().kind(),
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
		let address = resolve_address("app", Some(runtime.path()), uid, None, |_| {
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
	fn inherit_only_acl_grants_on_an_ancestor_allow_endpoint_discovery() -> io::Result<()> {
		let ancestor = private_tempdir()?;
		let runtime = ancestor.path().join("runtime");
		let directory = runtime.join("app");
		fs::create_dir(&runtime)?;
		fs::set_permissions(&runtime, fs::Permissions::from_mode(0o700))?;
		fs::create_dir(&directory)?;
		fs::set_permissions(&directory, fs::Permissions::from_mode(0o700))?;
		assert!(
			std::process::Command::new("chmod")
				.args(["+a", "everyone allow writeattr,file_inherit,only_inherit"])
				.arg(ancestor.path())
				.status()?
				.success()
		);
		let address = resolve_address("app", Some(&runtime), Uid::effective(), None, |_| {
			panic!("the precreated runtime endpoint should be usable")
		})?;
		assert_eq!(
			address,
			Address::unix_socket(directory.canonicalize()?.join("daemon.sock")).unwrap()
		);
		Ok(())
	}

	#[cfg(target_os = "macos")]
	#[test]
	fn private_endpoint_rejects_an_inherited_search_grant() -> io::Result<()> {
		let home = tempfile::tempdir_in("/tmp")?;
		fs::set_permissions(home.path(), fs::Permissions::from_mode(0o711))?;
		assert!(
			std::process::Command::new("chmod")
				.args(["+a", "everyone allow search,directory_inherit,only_inherit"])
				.arg(home.path())
				.status()?
				.success()
		);
		let error =
			fixture_home_address(home.path(), Uid::effective(), HOME_RUNTIME_DIRECTORY).unwrap_err();
		assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
		assert!(error.to_string().contains("directory traversal"), "{error}");
		assert!(home.path().read_dir()?.next().is_none());
		Ok(())
	}
}
