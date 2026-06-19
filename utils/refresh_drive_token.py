import requests
import json
import os

GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token"
GOOGLE_DRIVE_UPLOAD_URL = "https://www.googleapis.com/upload/drive/v3/files"
DEFAULT_CREDENTIALS_FILE = "credentials.json"
DEFAULT_TOKEN_FILE = "token.json"


def load_credentials(credentials_file=DEFAULT_CREDENTIALS_FILE):
    """Load OAuth2 credentials from a JSON file."""
    if not os.path.exists(credentials_file):
        raise FileNotFoundError(f"Credentials file not found: {credentials_file}")
    with open(credentials_file, "r") as f:
        return json.load(f)


def refresh_access_token(client_id, client_secret, refresh_token):
    """
    POST to Google's token endpoint to exchange a refresh token for a new access token.
    Returns the full token response dict, or None on failure.
    """
    payload = {
        "client_id": client_id,
        "client_secret": client_secret,
        "refresh_token": refresh_token,
        "grant_type": "refresh_token",
    }
    try:
        response = requests.post(GOOGLE_TOKEN_URL, data=payload, timeout=10)
        response.raise_for_status()
        return response.json()
    except requests.exceptions.HTTPError as e:
        print(f"   ! Token refresh HTTP error {e.response.status_code}: {e.response.text}")
        return None
    except requests.exceptions.RequestException as e:
        print(f"   ! Token refresh request failed: {e}")
        return None


def save_token(token_data, token_file=DEFAULT_TOKEN_FILE):
    """Persist token data to a JSON file for reuse."""
    with open(token_file, "w") as f:
        json.dump(token_data, f, indent=2)


def get_valid_token(credentials_file=DEFAULT_CREDENTIALS_FILE, token_file=DEFAULT_TOKEN_FILE):
    """
    Load credentials, refresh the Google Drive access token, save it, and return it.
    Returns the access token string, or None if credentials are missing or refresh fails.
    """
    try:
        creds = load_credentials(credentials_file)
    except FileNotFoundError as e:
        print(f"   ! Drive token refresh skipped: {e}")
        return None

    client_id = creds.get("client_id")
    client_secret = creds.get("client_secret")
    refresh_token = creds.get("refresh_token")

    if not all([client_id, client_secret, refresh_token]):
        print("   ! Drive token refresh skipped: credentials.json is missing required fields "
              "(client_id, client_secret, refresh_token).")
        return None

    token_data = refresh_access_token(client_id, client_secret, refresh_token)

    if not token_data or "access_token" not in token_data:
        print("   ! Drive token refresh failed: no access token in response.")
        return None

    save_token(token_data, token_file)
    expires_in = token_data.get("expires_in", "unknown")
    print(f"   ✓ Drive access token refreshed (expires in {expires_in}s)")
    return token_data["access_token"]


def upload_file_to_drive(local_path, drive_filename, access_token, mime_type="text/plain"):
    """
    Upload a local file to Google Drive using a valid access token.
    Returns the Drive file ID on success, or None on failure.
    """
    if not os.path.exists(local_path):
        print(f"   ! Upload skipped: file not found at {local_path}")
        return None

    metadata = json.dumps({"name": drive_filename})
    headers = {"Authorization": f"Bearer {access_token}"}

    try:
        with open(local_path, "rb") as f:
            file_content = f.read()

        response = requests.post(
            f"{GOOGLE_DRIVE_UPLOAD_URL}?uploadType=multipart",
            headers=headers,
            files={
                "metadata": ("metadata", metadata, "application/json; charset=UTF-8"),
                "file": (drive_filename, file_content, mime_type),
            },
            timeout=30,
        )
        response.raise_for_status()
        file_id = response.json().get("id")
        print(f"   ✓ Uploaded '{drive_filename}' to Google Drive (id: {file_id})")
        return file_id
    except requests.exceptions.HTTPError as e:
        print(f"   ! Drive upload HTTP error {e.response.status_code}: {e.response.text}")
        return None
    except requests.exceptions.RequestException as e:
        print(f"   ! Drive upload failed: {e}")
        return None


if __name__ == "__main__":
    token = get_valid_token()
    if token:
        print(f"Access token: {token[:20]}...")
    else:
        print("Token refresh failed.")
