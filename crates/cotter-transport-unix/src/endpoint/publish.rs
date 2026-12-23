use std::{
	ffi::OsString,
	fs, io,
	os::unix::fs::{MetadataExt as _, PermissionsExt as _},
	path::Path,
};

use nix::unistd::Uid;
use rustix::{
	fs::{CWD, RenameFlags, renameat_with},
	io::Errno,
};
use tempfile::TempDir;

use super::{unsupported_creation, verify_private_directory};

pub(super) fn create_private_directory(directory: &Path, uid: Uid) -> io::Result<()> {
	let staged = stage_directory(directory, uid)?;
	publish_directory(staged, directory)
}

fn stage_directory(directory: &Path, uid: Uid) -> io::Result<TempDir> {
	let parent = directory.parent().expect("endpoint has a trusted parent directory");
	let mut prefix = OsString::from(".cotter-");
	prefix.push(directory.file_name().expect("endpoint has a directory name"));
	prefix.push(".stage-");
	let staged = tempfile::Builder::new()
		.prefix(&prefix)
		.permissions(fs::Permissions::from_mode(0o700))
		.tempdir_in(parent)?;

	// Restore any owner bits masked by umask while the directory is still under its staging name.
	let mut metadata = fs::symlink_metadata(staged.path())?;
	if metadata.is_dir() && metadata.uid() == uid.as_raw() && metadata.mode() & 0o777 != 0o700 {
		fs::set_permissions(staged.path(), fs::Permissions::from_mode(0o700))?;
		metadata = fs::symlink_metadata(staged.path())?;
	}
	verify_private_directory(staged.path(), &metadata, uid)?;
	Ok(staged)
}

fn publish_directory(staged: TempDir, directory: &Path) -> io::Result<()> {
	match renameat_with(CWD, staged.path(), CWD, directory, RenameFlags::NOREPLACE) {
		Ok(()) => {
			let _ = staged.keep();
			Ok(())
		}
		// Another caller published first. The caller validates that directory as usual.
		Err(Errno::EXIST | Errno::NOTEMPTY) => Ok(()),
		Err(Errno::NOSYS | Errno::OPNOTSUPP | Errno::INVAL) => Err(unsupported_creation(directory)),
		Err(error) => Err(error.into()),
	}
}

#[cfg(test)]
mod tests {
	use std::{
		env,
		ffi::OsStr,
		process::{Command, Stdio},
	};

	use super::*;
	use crate::endpoint::{EndpointMode, home_address};

	const ENDPOINT: &str = ".example-runtime";

	#[test]
	fn concurrent_creators_publish_an_endpoint_with_final_owner_permissions() -> io::Result<()> {
		const TEST_HOME: &str = "COTTER_TEST_ENDPOINT_UMASK_HOME";
		if let Some(home) = env::var_os(TEST_HOME) {
			let home = Path::new(&home);
			home_address(
				home,
				Uid::effective(),
				ENDPOINT,
				OsStr::new("fixture-host"),
				EndpointMode::Create,
			)?;
			assert_eq!(fs::metadata(home.join(ENDPOINT))?.mode() & 0o777, 0o700);
			return Ok(());
		}

		let home = tempfile::tempdir_in("/tmp")?;
		let mut command = Command::new("sh");
		command
			.args(["-c", "umask 0777; exec \"$@\"", "cotter-umask-test"])
			.arg(env::current_exe()?)
			.args([
				"--exact",
				"endpoint::publish::tests::concurrent_creators_publish_an_endpoint_with_final_owner_permissions",
			])
			.env(TEST_HOME, home.path())
			.stdout(Stdio::piped())
			.stderr(Stdio::piped());
		let children = (0..3).map(|_| command.spawn()).collect::<io::Result<Vec<_>>>()?;
		for child in children {
			let output = child.wait_with_output()?;
			assert!(output.status.success(), "{output:?}");
		}
		assert_eq!(fs::metadata(home.path().join(ENDPOINT))?.mode() & 0o777, 0o700);
		assert_eq!(home.path().read_dir()?.count(), 1);
		Ok(())
	}

	#[test]
	fn an_abandoned_stage_does_not_block_endpoint_creation() -> io::Result<()> {
		let home = tempfile::tempdir_in("/tmp")?;
		let directory = home.path().join(ENDPOINT);
		let staged = stage_directory(&directory, Uid::effective())?;
		fs::set_permissions(staged.path(), fs::Permissions::from_mode(0o600))?;
		let abandoned = staged.keep();
		assert!(!directory.exists());

		home_address(
			home.path(),
			Uid::effective(),
			ENDPOINT,
			OsStr::new("fixture-host"),
			EndpointMode::Create,
		)?;
		assert_eq!(fs::metadata(directory)?.mode() & 0o777, 0o700);
		assert_eq!(fs::metadata(abandoned)?.mode() & 0o777, 0o600);
		Ok(())
	}

	#[test]
	fn publishing_later_preserves_the_first_directory() -> io::Result<()> {
		let home = tempfile::tempdir_in("/tmp")?;
		let directory = home.path().join(ENDPOINT);
		let first = stage_directory(&directory, Uid::effective())?;
		let second = stage_directory(&directory, Uid::effective())?;
		let first_inode = fs::symlink_metadata(first.path())?.ino();
		let losing_path = second.path().to_path_buf();

		publish_directory(first, &directory)?;
		publish_directory(second, &directory)?;

		let metadata = fs::symlink_metadata(&directory)?;
		assert_eq!(metadata.ino(), first_inode);
		assert_eq!(metadata.mode() & 0o777, 0o700);
		assert!(!losing_path.exists());
		Ok(())
	}
}
