from requests.auth import HTTPBasicAuth
import requests



def get_metadata(base_url: str, username: str, password: str) -> str:
    r = requests.get(
        f"{(base_url).rstrip('/')}/$metadata", 
        auth=HTTPBasicAuth(username, password),
        timeout=30
    )
    r.raise_for_status()
    return r.text



if __name__ == "__main__":
    import os
    print(get_metadata(
        os.environ.get("ODATA_BASE_URL"),
        os.environ.get("ODATA_USERNAME"),
        os.environ.get("ODATA_PASSWORD")
    ))