use std::{
	ffi::CStr,
	io,
	os::windows::io::{AsRawHandle as _, FromRawHandle as _, OwnedHandle},
	ptr,
};

use tokio::net::windows::named_pipe::{NamedPipeClient, NamedPipeServer, ServerOptions};
use windows_sys::Win32::{
	Foundation::{ERROR_INSUFFICIENT_BUFFER, ERROR_SUCCESS, LocalFree},
	Security::{
		Authorization::{
			ConvertSidToStringSidA, ConvertStringSecurityDescriptorToSecurityDescriptorW,
			GetSecurityInfo, SDDL_REVISION_1, SE_FILE_OBJECT,
		},
		GetTokenInformation, OWNER_SECURITY_INFORMATION, PSID, SECURITY_ATTRIBUTES, TOKEN_QUERY,
		TOKEN_USER, TokenSessionId, TokenUser,
	},
	System::{
		Pipes::GetNamedPipeServerSessionId,
		Threading::{GetCurrentProcess, OpenProcessToken},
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

	/// String form of the account SID.
	pub fn sid(&self) -> &str {
		&self.sid
	}

	/// The Windows desktop session ID from the process token.
	pub fn session(&self) -> u32 {
		self.session
	}

	pub(super) fn create_pipe(
		&self,
		options: &ServerOptions,
		name: &str,
	) -> io::Result<NamedPipeServer> {
		// Explicitly set the owner even when the token's default owner is an administrator group.
		let sddl: Vec<u16> =
			format!("O:{}D:P(A;;GA;;;{})", self.sid, self.sid).encode_utf16().chain([0]).collect();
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
		let descriptor = LocalAllocation(descriptor);
		let mut attributes = SECURITY_ATTRIBUTES {
			nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
			lpSecurityDescriptor: descriptor.0,
			bInheritHandle: 0,
		};
		// SAFETY: The descriptor and attributes live through the synchronous create call.
		unsafe {
			options.create_with_security_attributes_raw(
				name,
				(&mut attributes as *mut SECURITY_ATTRIBUTES).cast(),
			)
		}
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
		let mut descriptor = ptr::null_mut();
		// SAFETY: The outputs are writable and the other fields are omitted.
		let result = unsafe {
			GetSecurityInfo(
				handle,
				SE_FILE_OBJECT,
				OWNER_SECURITY_INFORMATION,
				&mut owner,
				ptr::null_mut(),
				ptr::null_mut(),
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
		Ok(())
	}
}

struct LocalAllocation(*mut core::ffi::c_void);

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
	use tokio::net::windows::named_pipe::ClientOptions;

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
