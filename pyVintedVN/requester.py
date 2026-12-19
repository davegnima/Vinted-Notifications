import contextlib
import json
import os
import random
import re
import sys
import threading
import time

import requests
from requests.exceptions import HTTPError

try:
    from curl_cffi import requests as cffi_requests
except ImportError:  # senza curl_cffi si resta su requests (impronta TLS di OpenSSL)
    cffi_requests = None

import db
import proxies

# Add the parent directory to sys.path to import logger
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from logger import get_logger
from pyVintedVN.settings import Urls

# Get logger for this module
logger = get_logger(__name__)


# Esiti per proxy (solo misura): ip:porta senza credenziali -> {codice: conteggio}.
# Ogni PROXY_ESITI_INTERVALLO secondi il processo scrive una riga riassuntiva.
PROXY_ESITI_INTERVALLO = int(os.environ.get("PROXY_ESITI_INTERVALLO", "600"))
_esiti_proxy = {}
_esiti_lock = threading.Lock()
_esiti_ultimo_log = time.monotonic()


def _chiave_proxy(proxy_dict):
    """ip:porta del proxy in uso ('diretto' senza proxy), mai le credenziali."""
    url = (proxy_dict or {}).get("https") or (proxy_dict or {}).get("http") or ""
    m = re.search(r"@([^/@]+)$", url) or re.search(r"//([^/@]+)$", url)
    return m.group(1) if m else "diretto"


def _registra_esito(proxy_dict, codice):
    """Conta l'esito di una richiesta e ogni tanto scrive il riepilogo PROXY ESITI."""
    global _esiti_ultimo_log
    with _esiti_lock:
        riga = _esiti_proxy.setdefault(_chiave_proxy(proxy_dict), {})
        riga[codice] = riga.get(codice, 0) + 1
        if time.monotonic() - _esiti_ultimo_log < PROXY_ESITI_INTERVALLO:
            return
        _esiti_ultimo_log = time.monotonic()
        dati = dict(_esiti_proxy)
        _esiti_proxy.clear()
    pezzi = []
    for chiave, esiti in sorted(dati.items(), key=lambda kv: -sum(kv[1].values())):
        tot = sum(esiti.values())
        ok = esiti.get("200", 0)
        dettaglio = ",".join(f"{c}:{n}" for c, n in sorted(esiti.items()))
        pezzi.append(f"{chiave} tot={tot} ok={ok} ({dettaglio})")
    logger.info(f"PROXY ESITI | proxy={len(dati)} | " + " | ".join(pezzi))


class Requester:
    """
    A class for handling HTTP requests to Vinted.

    This class manages session headers, cookies, and provides methods for making
    HTTP requests with retry logic for handling authentication issues.

    Since September 2026 the catalogue lives on api.vinted.<tld>/svc-catalogue and
    requires a bearer token. The token is the `access_token_web` cookie handed out
    by the www host on any plain request, so no account or API key is needed.
    """

    def __init__(self, debug=False):
        """
        Initialize the Requester with default headers and session.

        Sets up the request headers with a randomly selected User-Agent,
        initializes the session, and configures default settings.

        Args:
            debug (bool, optional): Whether to print debug messages. Defaults to False.
        """

        # Add the parent directory to sys.path to import db
        sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

        self.locale = "www.vinted.fr"
        self.VINTED_AUTH_URL = f"https://{self.locale}/"
        self.MAX_RETRIES = 3
        self.session = self._nuova_sessione()
        self.debug = debug
        self._refresh_headers()

        if self.debug:
            logger.debug(f"Using User-Agent: {self.HEADER['User-Agent']}")

    @staticmethod
    def _impronta():
        """Profilo browser da imitare (env VINTED_IMPERSONATE, default chrome; vuoto = spento)."""
        if cffi_requests is None:
            return ""
        return os.environ.get("VINTED_IMPERSONATE", "chrome").strip()

    def _nuova_sessione(self):
        """Sessione con impronta TLS/HTTP2 da browser vero, se disponibile."""
        impronta = self._impronta()
        if impronta:
            return cffi_requests.Session(impersonate=impronta)
        return requests.Session()

    def _refresh_headers(self):
        """
        Rebuild the session headers, picking a fresh User-Agent from the database.

        No explicit Host header is set: requests derives it from the URL, which
        matters now that auth (www.vinted.<tld>) and data (api.vinted.<tld>) live
        on two different hosts.
        """
        user_agents_json = db.get_parameter("user_agents")
        default_headers_json = db.get_parameter("default_headers")

        # Parse JSON strings
        user_agents = json.loads(user_agents_json) if user_agents_json else []
        default_headers = (
            json.loads(default_headers_json) if default_headers_json else {}
        )

        self.HEADER = {
            # Grabs a user agent from the database
            "User-Agent": random.choice(user_agents) if user_agents else "Mozilla/5.0",
            **(default_headers or {}),
        }
        if self._impronta():
            # lo User-Agent lo mette il profilo browser: uno diverso non coinciderebbe con l'impronta TLS
            self.HEADER.pop("User-Agent", None)
        self.session.headers.update(self.HEADER)

    def set_locale(self, locale):
        """
        Set the locale of the requester.

        Updates the authentication URL and headers to use the specified locale.

        Args:
            locale (str): The locale domain to use (e.g., 'www.vinted.fr', 'www.vinted.de')
        """
        self.locale = locale
        self.VINTED_AUTH_URL = f"https://{locale}/"
        self._refresh_headers()
        if self.debug:
            logger.debug(
                f"Locale set to {locale} with User-Agent: {self.HEADER['User-Agent']}"
            )

    def get_api_host(self):
        """
        Return the API host matching the current locale.

        'www.vinted.nl' becomes 'api.vinted.nl'. Locales that do not carry the
        'www.' prefix simply get 'api.' prepended.

        Returns:
            str: The host serving the catalogue API.
        """
        locale = self.locale
        locale = locale.removeprefix(Urls.VINTED_AUTH_HOST_PREFIX)
        return f"{Urls.VINTED_API_HOST_PREFIX}{locale}"

    def _auth_headers(self):
        """
        Build the per-request authentication headers for the catalogue API.

        Returns:
            dict: Authorization and anonymous-id headers, plus a Referer the API expects.
        """
        headers = {
            "Accept": "application/json, text/plain, */*",
            "Accept-Language": "it-IT,it;q=0.9,en-US;q=0.8,en;q=0.7",
            "Referer": self.VINTED_AUTH_URL,
            "Origin": self.VINTED_AUTH_URL.rstrip("/"),
            # Cloudflare's bot-mitigation ("Cf-Mitigated: challenge") blocks requests
            # missing these fetch-metadata headers, even with a valid bearer token
            # and a clean residential-quality IP. A real browser always sends them
            # on a cross-origin XHR/fetch call, so their absence alone is enough to
            # get flagged. Confirmed by isolating the variable: identical request,
            # same IP, same token -> 403 without these headers, 200 with them.
            "Sec-Fetch-Site": "same-site",
            "Sec-Fetch-Mode": "cors",
            "Sec-Fetch-Dest": "empty",
        }
        token = self.session.cookies.get("access_token_web")
        anon_id = self.session.cookies.get("anon_id")
        if token:
            headers["Authorization"] = f"Bearer {token}"
        if anon_id:
            headers["x-anon-id"] = anon_id
        return headers

    def get(self, url, params=None):
        """
        Make a GET request with retry logic.

        If the API rejects the bearer token (401/403), the cookies are refreshed
        and the request is retried up to MAX_RETRIES times.

        Args:
            url (str): The URL to request
            params (dict, optional): Query parameters for the request

        Returns:
            requests.Response: The response object if successful

        Raises:
            HTTPError: If the request fails after all retries
        """

        # Set a random proxy for this request
        proxy_configured = proxies.configure_proxy(self.session)
        if self.debug and proxy_configured:
            logger.debug(f"Using proxy: {proxies.mask_proxy(self.session.proxies)}")

        # The API is token-gated, so make sure we hold one before the first call.
        if not self.session.cookies.get("access_token_web"):
            self.set_cookies()

        tried = 0
        new_session = False
        while tried < self.MAX_RETRIES:
            tried += 1
            try:
                risposta = self.session.get(
                    url, params=params, headers=self._auth_headers()
                )
            except Exception as errore:
                _registra_esito(self.session.proxies, type(errore).__name__)
                raise
            _registra_esito(self.session.proxies, str(risposta.status_code))
            with contextlib.closing(risposta) as response:
                if response.status_code == 200:
                    return response
                elif response.status_code in (401, 403) and tried < self.MAX_RETRIES:
                    logger.warning(
                        f"Token rejected ({response.status_code}), refreshing {tried}/{self.MAX_RETRIES}"
                    )
                    self.set_cookies()
                elif tried == self.MAX_RETRIES:
                    # If we've reached max retries, return the last response
                    # even if it's not a 200 status code

                    # New try : if we still get a 401 or 403, we reset the session
                    if response.status_code in (401, 403) and not new_session:
                        # Log the error details, including headers and body snippet
                        logger.error(
                            f"Received {response.status_code} error for URL: {url}\n"
                            f"Response headers: {dict(response.headers)}\n"
                            f"Response body (first 500 chars): {response.text[:500]}"
                        )

                        new_session = True
                        self.session = self._nuova_sessione()
                        self._refresh_headers()
                        # proxy
                        proxy_configured = proxies.configure_proxy(self.session)
                        self.set_cookies()
                        if self.debug:
                            logger.debug(
                                f"Session reset due to {response.status_code} error"
                            )
                        tried = 0
                        continue
                    return response

        # This should only happen if the loop exits without returning
        raise HTTPError(
            f"Failed to get a valid response after {self.MAX_RETRIES} attempts"
        )

    def post(self, url, params=None):
        """
        Make a POST request.

        Args:
            url (str): The URL to request
            params (dict, optional): Parameters for the request

        Returns:
            requests.Response: The response object if successful

        Raises:
            HTTPError: If the request fails
        """
        # Set a random proxy for this request
        proxy_configured = proxies.configure_proxy(self.session)
        if self.debug and proxy_configured:
            logger.debug(f"Using proxy: {proxies.mask_proxy(self.session.proxies)}")

        response = self.session.post(url, params)
        response.raise_for_status()
        return response

    def set_cookies(self):
        """
        Reset and fetch new cookies for authentication.

        Clears the current session cookies and makes a HEAD request to the Vinted
        www host, which hands back both `access_token_web` (the API bearer token)
        and `anon_id`. HEAD is enough and avoids downloading the ~2MB homepage.
        """
        self.session.cookies.clear()
        try:
            self.session.head(self.VINTED_AUTH_URL)
            if not self.session.cookies.get("access_token_web"):
                logger.warning(
                    f"No access_token_web cookie returned by {self.VINTED_AUTH_URL}"
                )
            elif self.debug:
                logger.debug("Cookies set!")
        except Exception:
            if self.debug:
                logger.error(
                    "There was an error fetching cookies for vinted", exc_info=True
                )

    def update_cookies(self, cookies: dict):
        """
        Update the session cookies with the provided dictionary.

        Args:
            cookies (dict): Dictionary of cookies to update
        """
        self.session.cookies.update(cookies)
        if self.debug:
            logger.debug(f"Cookies manually updated ({len(cookies)} cookies received)")

    # Alias for backward compatibility
    setLocale = set_locale
    setCookies = set_cookies


# Singleton instance of the Requester class
requester = Requester()
