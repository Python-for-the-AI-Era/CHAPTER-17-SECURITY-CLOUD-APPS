import secrets, hashlib
from datetime import datetime, timedelta, timezone
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives.asymmetric import rsa, padding
from cryptography.hazmat.primitives import hashes, serialization
import jwt
from passlib.context import CryptContext

# ── Secrets module — cryptographically secure randomness ──
secrets.token_bytes(32)            # 256-bit key — use for JWT secrets
secrets.token_hex(32)              # 64-char hex string
secrets.token_urlsafe(32)          # URL-safe base64, good for reset tokens
secrets.compare_digest(a, b)        # constant-time compare — prevents timing attacks

# ── Password hashing — passlib ────────────────────────────
pwd_context = CryptContext(schemes=["argon2"], deprecated="auto")
# argon2 is the winner of the Password Hashing Competition — use it
# fallback: bcrypt (also fine, slightly older)
hashed = pwd_context.hash("user_password")
pwd_context.verify("user_password", hashed)    # True/False
pwd_context.needs_update(hashed)               # True if old scheme — rehash on login

# bcrypt directly
from passlib.hash import bcrypt
hashed = bcrypt.hash("password", rounds=12)    # rounds=12 ~ 300ms (intentionally slow)
bcrypt.verify("password", hashed)

# ── JWT — PyJWT ───────────────────────────────────────────
SECRET_KEY = secrets.token_hex(32)
ALGORITHM  = "HS256"

def create_access_token(user_id: int, expires_delta: timedelta = timedelta(minutes=30)) -> str:
    payload = {
        "sub": str(user_id),
        "exp": datetime.now(timezone.utc) + expires_delta,
        "iat": datetime.now(timezone.utc),
        "jti": secrets.token_hex(16),      # JWT ID — for revocation
    }
    return jwt.encode(payload, SECRET_KEY, algorithm=ALGORITHM)

def decode_token(token: str) -> dict:
    try:
        payload = jwt.decode(token, SECRET_KEY, algorithms=[ALGORITHM],
                              options={"verify_exp": True})
        return payload
    except jwt.ExpiredSignatureError:
        raise HTTPException(401, "Token expired")
    except jwt.InvalidTokenError:
        raise HTTPException(401, "Invalid token")

# RS256 — asymmetric (for microservices)
private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
public_key  = private_key.public_key()
token = jwt.encode(payload, private_key, algorithm="RS256")
jwt.decode(token, public_key, algorithms=["RS256"])  # only public key needed to verify

# ── Symmetric encryption — Fernet ─────────────────────────
key = Fernet.generate_key()              # store securely in env/secrets manager
f   = Fernet(key)
ciphertext = f.encrypt(b"sensitive data")
plaintext  = f.decrypt(ciphertext)        # raises InvalidToken if tampered

# MultiFernet — key rotation
from cryptography.fernet import MultiFernet
mf = MultiFernet([Fernet(new_key), Fernet(old_key)])  # tries new first
mf.rotate(old_ciphertext)                              # re-encrypt with new key

# ── Asymmetric encryption — RSA ───────────────────────────
private_key = rsa.generate_private_key(public_exponent=65537, key_size=4096)
encrypted = public_key.encrypt(
    b"message",
    padding.OAEP(mgf=padding.MGF1(hashes.SHA256()), algorithm=hashes.SHA256(), label=None)
)
decrypted = private_key.decrypt(encrypted, padding.OAEP(...))

# Digital signature
signature = private_key.sign(data, padding.PSS(...), hashes.SHA256())
public_key.verify(signature, data, padding.PSS(...), hashes.SHA256())  # raises if invalid

# ── OWASP common defences ─────────────────────────────────
# SQL Injection — use parameterised queries, never string format
# XSS — use bleach.clean() or Jinja2 auto-escaping (on by default)
# CSRF — use fastapi-csrf-protect or SameSite=Strict cookies
# ReDOS — set re.match() timeout or use regex crate in Rust
# Timing attacks — always use secrets.compare_digest() not ==