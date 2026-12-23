use std::{
	ffi::CStr,
	fmt::Write as _,
	io,
	os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle},
	ptr, slice,
};

use cotter_transport::{AddressError, PipeName};
use sha2::{Digest, Sha256};
use tokio::net::windows::named_pipe::{NamedPipeClient, NamedPipeServer, ServerOptions};
use windows_sys::{
	Wdk::System::SystemServices::RtlUpcaseUnicodeChar,
	Win32::{
		Foundation::{ERROR_INSUFFICIENT_BUFFER, ERROR_SUCCESS, INVALID_HANDLE_VALUE, LocalFree},
		Security::{
			ACCESS_ALLOWED_ACE, ACE_HEADER, ACL, ACL_SIZE_INFORMATION, AclSizeInformation,
			Authorization::{
				ConvertSidToStringSidA, ConvertStringSecurityDescriptorToSecurityDescriptorW,
				GetSecurityInfo, SDDL_REVISION_1, SE_FILE_OBJECT,
			},
			DACL_SECURITY_INFORMATION, GetAce, GetAclInformation, GetLengthSid, GetTokenInformation,
			INHERIT_ONLY_ACE, IsValidAcl, OWNER_SECURITY_INFORMATION, PSID, SECURITY_ATTRIBUTES,
			TOKEN_QUERY, TOKEN_USER, TokenSessionId, TokenUser,
		},
		Storage::FileSystem::{
			FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_FLAG_OVERLAPPED, PIPE_ACCESS_DUPLEX,
		},
		System::{
			Pipes::{
				CreateNamedPipeW, GetNamedPipeServerSessionId, PIPE_READMODE_BYTE,
				PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_BYTE, PIPE_UNLIMITED_INSTANCES,
			},
			SystemServices::ACCESS_ALLOWED_ACE_TYPE,
			Threading::{GetCurrentProcess, OpenProcessToken},
		},
	},
};

/// The current process's Windows account and desktop session.
#[derive(Debug)]
pub struct PipeIdentity {
	sid: String,
	session: u32,
}

impl PipeIdentity {
	/// Reads the current process token.
	pub fn current() -> io::Result<Self> {
		let token = current_token()?;
		let sid = account_sid(&token)?;
		let mut session = 0_u32;
		let mut returned = 0;
		// SAFETY: The token is live, and both outputs point to writable u32 values.
		if unsafe {
			GetTokenInformation(
				token.as_raw_handle(),
				TokenSessionId,
				(&mut session as *mut u32).cast(),
				size_of::<u32>() as u32,
				&mut returned,
			)
		} == 0
		{
			return Err(io::Error::last_os_error());
		}
		Ok(Self {
			sid,
			session,
		})
	}

	/// The Windows account SID from the process token.
	pub fn sid(&self) -> &str {
		&self.sid
	}

	/// The Windows desktop session ID from the process token.
	pub fn session(&self) -> u32 {
		self.session
	}

	pub(super) fn scope_name(&self, name: &PipeName) -> io::Result<PipeName> {
		let app = canonical_app_name(name)?;
		let scope = format!("{}-{}", self.sid, self.session);
		let scoped = match PipeName::new(format!("{app}-cotter-restricted-{scope}")) {
			Err(AddressError::TooLong {
				..
			}) => {
				// Shorten only the app portion. The full SID and session still distinguish scopes.
				let digest = Sha256::digest(app.as_bytes());
				let mut hex = String::with_capacity(32);
				for byte in &digest[..16] {
					write!(hex, "{byte:02x}").expect("writing to a String succeeds");
				}
				PipeName::new(format!("cotter-rh-{hex}-{scope}"))
			}
			result => result,
		};
		scoped.map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
	}

	pub(super) fn create_pipe(
		&self,
		options: &ServerOptions,
		name: &str,
	) -> io::Result<NamedPipeServer> {
		create_pipe_with_sddl(options, name, &self.pipe_sddl())
	}

	pub(super) fn claim_pipe(&self, name: &str) -> io::Result<OwnedHandle> {
		let name: Vec<u16> = name.encode_utf16().chain([0]).collect();
		with_pipe_security(&self.pipe_sddl(), |attributes| {
			// Use the same mode and buffer sizes as the worker's ServerOptions.
			// SAFETY: The name is nul-terminated and the attributes live through the call.
			let handle = unsafe {
				CreateNamedPipeW(
					name.as_ptr(),
					PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED | FILE_FLAG_FIRST_PIPE_INSTANCE,
					PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_REJECT_REMOTE_CLIENTS,
					PIPE_UNLIMITED_INSTANCES,
					65536,
					65536,
					0,
					attributes,
				)
			};
			if handle == INVALID_HANDLE_VALUE {
				return Err(io::Error::last_os_error());
			}
			// SAFETY: CreateNamedPipeW returned a new handle owned by this process.
			Ok(unsafe { OwnedHandle::from_raw_handle(handle) })
		})
	}

	fn pipe_sddl(&self) -> String {
		// Explicitly set the owner even when the token's default owner is an administrator group.
		format!("O:{}D:P(A;;GA;;;{})", self.sid, self.sid)
	}

	pub(super) fn verify(&self, client: &NamedPipeClient) -> io::Result<()> {
		let handle = client.as_raw_handle();
		let mut session = 0;
		// SAFETY: The pipe handle is live and the session output is writable.
		if unsafe { GetNamedPipeServerSessionId(handle, &mut session) } == 0 {
			return Err(io::Error::last_os_error());
		}
		if session != self.session {
			return Err(io::Error::new(
				io::ErrorKind::PermissionDenied,
				"the named pipe server is in another Windows session",
			));
		}
		let mut owner = ptr::null_mut();
		let mut dacl = ptr::null_mut();
		let mut descriptor = ptr::null_mut();
		// SAFETY: The outputs are writable and the other fields are omitted.
		let result = unsafe {
			GetSecurityInfo(
				handle,
				SE_FILE_OBJECT,
				OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
				&mut owner,
				ptr::null_mut(),
				&mut dacl,
				ptr::null_mut(),
				&mut descriptor,
			)
		};
		if result != ERROR_SUCCESS {
			return Err(io::Error::from_raw_os_error(result as i32));
		}
		let _descriptor = LocalAllocation(descriptor);
		if owner.is_null() || sid_text(owner)? != self.sid {
			return Err(io::Error::new(
				io::ErrorKind::PermissionDenied,
				"the named pipe is owned by another Windows account",
			));
		}
		// SAFETY: The owner SID was verified above and both pointers are backed by the live descriptor.
		if !unsafe { dacl_allows_only_owner(dacl, owner) } {
			return Err(io::Error::new(
				io::ErrorKind::PermissionDenied,
				"the named pipe DACL does not match the restricted account policy",
			));
		}
		Ok(())
	}
}

/// `dacl` may be null. A non-null DACL and the valid owner SID must borrow a live descriptor.
unsafe fn dacl_allows_only_owner(dacl: *const ACL, owner: PSID) -> bool {
	// SAFETY: The DACL, when present, is backed by the Windows security descriptor.
	if dacl.is_null() || unsafe { IsValidAcl(dacl) } == 0 {
		return false;
	}
	let mut info = ACL_SIZE_INFORMATION::default();
	// SAFETY: The DACL is valid and the output buffer matches AclSizeInformation.
	if unsafe {
		GetAclInformation(
			dacl,
			(&mut info as *mut ACL_SIZE_INFORMATION).cast(),
			size_of::<ACL_SIZE_INFORMATION>() as u32,
			AclSizeInformation,
		)
	} == 0
		|| info.AceCount != 1
	{
		return false;
	}
	let mut ace = ptr::null_mut();
	// SAFETY: The validated DACL contains one entry and the output pointer is writable.
	if unsafe { GetAce(dacl, 0, &mut ace) } == 0 || ace.is_null() {
		return false;
	}
	// SAFETY: GetAce returned the entry in the validated DACL, starting with its ACE_HEADER.
	let header = unsafe { &*ace.cast::<ACE_HEADER>() };
	if u32::from(header.AceType) != ACCESS_ALLOWED_ACE_TYPE
		|| u32::from(header.AceFlags) & INHERIT_ONLY_ACE != 0
	{
		return false;
	}
	let sid_offset = std::mem::offset_of!(ACCESS_ALLOWED_ACE, SidStart);
	// SAFETY: The caller supplied a valid owner SID from the descriptor.
	let sid_size = unsafe { GetLengthSid(owner) } as usize;
	if usize::from(header.AceSize) < sid_offset + sid_size {
		return false;
	}
	// SAFETY: The standard allow entry is large enough for the mask and a SID of the owner's size.
	// Compare the bounded SID bytes without trusting a length encoded by the trustee SID.
	unsafe {
		let owner = slice::from_raw_parts(owner.cast::<u8>(), sid_size);
		let trustee = slice::from_raw_parts(ace.cast::<u8>().add(sid_offset), sid_size);
		(*ace.cast::<ACCESS_ALLOWED_ACE>()).Mask != 0 && trustee == owner
	}
}

fn create_pipe_with_sddl(
	options: &ServerOptions,
	name: &str,
	sddl: &str,
) -> io::Result<NamedPipeServer> {
	with_pipe_security(sddl, |attributes| {
		// SAFETY: The descriptor and attributes live through the synchronous create call.
		unsafe { options.create_with_security_attributes_raw(name, attributes.cast()) }
	})
}

fn with_pipe_security<T>(
	sddl: &str,
	create: impl FnOnce(*mut SECURITY_ATTRIBUTES) -> io::Result<T>,
) -> io::Result<T> {
	let descriptor = LocalAllocation::from_sddl(sddl)?;
	let mut attributes = SECURITY_ATTRIBUTES {
		nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
		lpSecurityDescriptor: descriptor.0,
		bInheritHandle: 0,
	};
	create(&mut attributes)
}

fn canonical_app_name(name: &PipeName) -> io::Result<String> {
	// NT case-insensitive comparisons uppercase individual UTF-16 code units. Apply the same
	// mapping before checking the byte limit, since equivalent spellings can differ in UTF-8 size.
	let uppercase: Vec<u16> = name
		.as_str()
		.encode_utf16()
		.map(|unit| {
			// SAFETY: The function takes and returns a code unit by value.
			unsafe { RtlUpcaseUnicodeChar(unit) }
		})
		.collect();
	let mut canonical = String::from_utf16(&uppercase)
		.map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
	// Retain the original digest input for ASCII-only application names.
	canonical.make_ascii_lowercase();
	Ok(canonical)
}

struct LocalAllocation(*mut core::ffi::c_void);

impl LocalAllocation {
	fn from_sddl(sddl: &str) -> io::Result<Self> {
		let sddl: Vec<u16> = sddl.encode_utf16().chain([0]).collect();
		let mut descriptor = ptr::null_mut();
		// SAFETY: The SDDL string is nul-terminated and the descriptor output is writable.
		if unsafe {
			ConvertStringSecurityDescriptorToSecurityDescriptorW(
				sddl.as_ptr(),
				SDDL_REVISION_1,
				&mut descriptor,
				ptr::null_mut(),
			)
		} == 0
		{
			return Err(io::Error::last_os_error());
		}
		Ok(Self(descriptor))
	}
}

impl Drop for LocalAllocation {
	fn drop(&mut self) {
		// SAFETY: Windows allocated this buffer for the caller via LocalAlloc.
		unsafe { LocalFree(self.0) };
	}
}

fn current_token() -> io::Result<OwnedHandle> {
	let mut token = ptr::null_mut();
	// SAFETY: `token` points to storage for the new process token handle.
	if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
		return Err(io::Error::last_os_error());
	}
	// SAFETY: A successful call creates a handle that the caller owns.
	Ok(unsafe { OwnedHandle::from_raw_handle(token) })
}

fn account_sid(token: &OwnedHandle) -> io::Result<String> {
	let mut size = 0;
	// SAFETY: A null buffer with zero length requests the required buffer size.
	if unsafe { GetTokenInformation(token.as_raw_handle(), TokenUser, ptr::null_mut(), 0, &mut size) }
		== 0
	{
		let error = io::Error::last_os_error();
		if error.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
			return Err(error);
		}
	}
	if (size as usize) < size_of::<TOKEN_USER>() {
		return Err(io::Error::other("the process token returned incomplete user information"));
	}

	let mut buffer = vec![0_usize; (size as usize).div_ceil(size_of::<usize>())];
	// SAFETY: `buffer` is pointer-aligned and has at least `size` writable bytes.
	if unsafe {
		GetTokenInformation(
			token.as_raw_handle(),
			TokenUser,
			buffer.as_mut_ptr().cast(),
			size,
			&mut size,
		)
	} == 0
	{
		return Err(io::Error::last_os_error());
	}

	// SAFETY: The successful query wrote a TOKEN_USER and its SID to `buffer`.
	let user = unsafe { &*buffer.as_ptr().cast::<TOKEN_USER>() };
	sid_text(user.User.Sid)
}

fn sid_text(owner: PSID) -> io::Result<String> {
	let mut sid = ptr::null_mut();
	// SAFETY: `owner` borrows a SID from a live Windows allocation and `sid` is writable.
	if unsafe { ConvertSidToStringSidA(owner, &mut sid) } == 0 {
		return Err(io::Error::last_os_error());
	}
	// SAFETY: The API returns a null-terminated ASCII SID string allocated by Windows.
	let text = unsafe { CStr::from_ptr(sid.cast()) }.to_str().map(str::to_owned);
	// SAFETY: `sid` is the allocation returned by ConvertSidToStringSidA.
	unsafe { LocalFree(sid.cast()) };
	text.map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

#[cfg(test)]
mod tests {
	use super::*;
	use cotter_transport::{Address, Listener};
	use tokio::net::windows::named_pipe::ClientOptions;
	use windows_sys::Win32::Security::{GetSecurityDescriptorDacl, GetSecurityDescriptorOwner};

	#[test]
	fn application_endpoint_includes_the_current_account_and_session() -> io::Result<()> {
		let identity = PipeIdentity::current()?;
		assert!(identity.sid().starts_with("S-1-"));
		assert_eq!(
			crate::application_address("example")?.to_string(),
			format!(r"\\.\pipe\example-cotter-restricted-{}-{}", identity.sid(), identity.session())
		);
		Ok(())
	}

	#[test]
	fn inferred_names_distinguish_accounts_and_sessions() {
		let app = PipeName::new("example").unwrap();
		let mut identity = PipeIdentity {
			sid: "S-1-5-21-1000".to_owned(),
			session: 42,
		};
		let scoped = identity.scope_name(&app).unwrap();
		assert_eq!(scoped.as_str(), "example-cotter-restricted-S-1-5-21-1000-42");
		assert_eq!(identity.scope_name(&app).unwrap(), scoped);

		identity.session = 43;
		assert_ne!(identity.scope_name(&app).unwrap(), scoped);
		identity.session = 42;
		identity.sid = "S-1-5-21-1001".to_owned();
		assert_ne!(identity.scope_name(&app).unwrap(), scoped);
	}

	#[test]
	fn long_inferred_names_keep_the_full_account_and_session() {
		let identity = PipeIdentity {
			sid: format!("S-1-0xffffffffffff{}", "-4294967295".repeat(15)),
			session: u32::MAX,
		};
		let max_app_bytes = 256 - r"\\.\pipe\".len();
		let app = PipeName::new("a".repeat(max_app_bytes)).unwrap();
		let scoped = identity.scope_name(&app).unwrap();
		assert_eq!(
			scoped.as_str(),
			format!("cotter-rh-d1c97f05a04d45d67be0d82b39f93d8e-{}-{}", identity.sid, identity.session),
		);
		let uppercase = PipeName::new("A".repeat(max_app_bytes)).unwrap();
		let other = PipeName::new(format!("{}b", "a".repeat(max_app_bytes - 1))).unwrap();
		assert_eq!(identity.scope_name(&uppercase).unwrap(), scoped);
		assert_ne!(identity.scope_name(&other).unwrap(), scoped);
	}

	#[tokio::test]
	async fn long_unicode_case_variants_dial_the_same_restricted_pipe() -> io::Result<()> {
		let prefix = format!("cotter-case-{}-{}", std::process::id(), "a".repeat(220));
		let upper = crate::application_address(&format!("{prefix}É"))?;
		let lower = crate::application_address(&format!("{prefix}é"))?;
		let other = crate::application_address(&format!("{prefix}e"))?;
		assert!(matches!(&upper, Address::NamedPipe(name) if name.as_str().starts_with("cotter-rh-")));
		assert_eq!(upper, lower);
		assert_ne!(upper, other);

		let mut listener = crate::bind_restricted(&upper)?;
		listener.prepare()?;
		let _client = crate::connect_with_policy(&lower, true).await?;
		let _connection =
			tokio::time::timeout(std::time::Duration::from_secs(5), listener.accept()).await??;
		Ok(())
	}

	#[test]
	fn case_mapping_happens_before_the_readable_name_length_check() {
		let identity = PipeIdentity {
			sid: "S-1-5-21-1000".to_owned(),
			session: 42,
		};
		let suffix = "-cotter-restricted-S-1-5-21-1000-42";
		let max_app_bytes = 256 - r"\\.\pipe\".len() - suffix.len();
		let prefix = "a".repeat(max_app_bytes - 'ɐ'.len_utf8());
		let lower = PipeName::new(format!("{prefix}ɐ")).unwrap();
		let upper = PipeName::new(format!("{prefix}Ɐ")).unwrap();
		assert!(PipeName::new(format!("{}{suffix}", lower.as_str())).is_ok());
		assert!(matches!(
			PipeName::new(format!("{}{suffix}", upper.as_str())),
			Err(AddressError::TooLong { .. })
		));

		let scoped = identity.scope_name(&lower).unwrap();
		assert!(scoped.as_str().starts_with("cotter-rh-"));
		assert_eq!(identity.scope_name(&upper).unwrap(), scoped);
	}

	#[test]
	fn restricted_dacl_requires_one_effective_allow_for_the_owner() -> io::Result<()> {
		let cases = [
			("", false),
			("D:NO_ACCESS_CONTROL", false),
			("D:", false),
			("D:(A;;GA;;;S-1-5-21-1001)", false),
			("D:(A;CIIO;GA;;;S-1-5-21-1000)", false),
			("D:(A;;GA;;;S-1-5-21-1000)(A;;GR;;;S-1-5-21-1000)", false),
			("D:P(A;;GA;;;S-1-5-21-1000)", true),
		];
		for (dacl_sddl, expected) in cases {
			let descriptor = LocalAllocation::from_sddl(&format!("O:S-1-5-21-1000{dacl_sddl}"))?;
			let mut owner = ptr::null_mut();
			let mut dacl = ptr::null_mut();
			let mut present = 0;
			let mut defaulted = 0;
			// SAFETY: The descriptor is live and all outputs are writable.
			if unsafe {
				GetSecurityDescriptorOwner(descriptor.0, &mut owner, &mut defaulted) == 0
					|| GetSecurityDescriptorDacl(descriptor.0, &mut present, &mut dacl, &mut defaulted) == 0
			} {
				return Err(io::Error::last_os_error());
			}
			assert!(!owner.is_null());
			// SAFETY: The SDDL specifies a valid owner, and both outputs borrow the live descriptor.
			assert_eq!(unsafe { dacl_allows_only_owner(dacl, owner) }, expected, "{dacl_sddl}");
		}
		Ok(())
	}

	#[tokio::test]
	async fn restricted_dial_rejects_an_extra_grant_on_a_pipe_with_matching_identity()
	-> io::Result<()> {
		let address = Address::named_pipe(format!("cotter-dacl-test-{}", std::process::id())).unwrap();
		let name = address.to_string();
		let identity = PipeIdentity::current()?;
		let sddl = format!("O:{0}D:P(A;;GA;;;{0})(A;;GR;;;WD)", identity.sid);
		let mut options = ServerOptions::new();
		options.first_pipe_instance(true);
		let _server = create_pipe_with_sddl(&options, &name, &sddl)?;

		let error = crate::connect_with_policy(&address, true)
			.await
			.err()
			.expect("restricted dial must reject the extra grant");
		assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
		assert!(
			error.to_string().contains("DACL does not match the restricted account policy"),
			"{error}"
		);

		options.first_pipe_instance(false);
		let _successor = create_pipe_with_sddl(&options, &name, &sddl)?;
		let _client = crate::connect_with_policy(&address, false).await?;
		Ok(())
	}

	#[tokio::test]
	async fn verifies_current_account_and_session_on_the_connected_handle() -> io::Result<()> {
		let name = format!(r"\\.\pipe\cotter-verified-test-{}", std::process::id());
		let mut expected = PipeIdentity::current()?;
		let mut options = ServerOptions::new();
		options.first_pipe_instance(true);
		let _server = expected.create_pipe(&options, &name)?;
		let client = ClientOptions::new().open(&name)?;
		expected.verify(&client)?;
		expected.session = expected.session.wrapping_add(1);
		assert_eq!(expected.verify(&client).unwrap_err().kind(), io::ErrorKind::PermissionDenied);
		expected.session = expected.session.wrapping_sub(1);
		expected.sid.clear();
		assert_eq!(expected.verify(&client).unwrap_err().kind(), io::ErrorKind::PermissionDenied);
		Ok(())
	}
}
