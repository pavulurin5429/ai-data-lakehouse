"""JWT auth with role-based and row-level security."""
import os
from datetime import datetime, timedelta
from typing import Optional
from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer, OAuth2PasswordRequestForm
from jose import JWTError, jwt
from passlib.context import CryptContext
from pydantic import BaseModel

JWT_SECRET = os.getenv("JWT_SECRET", "change-me-in-production-min-32-chars")
ALGORITHM = "HS256"
TOKEN_EXPIRE_MINUTES = 60

pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
oauth2_scheme = OAuth2PasswordBearer(tokenUrl="/auth/token")

# In production, replace with DB lookup
USERS_DB = {
    "admin": {
        "username": "admin",
        "hashed_password": pwd_context.hash("admin123"),
        "roles": ["admin"],
        "allowed_domains": ["cms", "financial", "supply_chain"],
    },
    "analyst_cms": {
        "username": "analyst_cms",
        "hashed_password": pwd_context.hash("analyst123"),
        "roles": ["analyst"],
        "allowed_domains": ["cms"],
    },
    "analyst_finance": {
        "username": "analyst_finance",
        "hashed_password": pwd_context.hash("finance123"),
        "roles": ["analyst"],
        "allowed_domains": ["financial"],
    },
}


class Token(BaseModel):
    access_token: str
    token_type: str
    expires_in: int


class TokenData(BaseModel):
    username: Optional[str] = None
    roles: list[str] = []
    allowed_domains: list[str] = []


class User(BaseModel):
    username: str
    roles: list[str]
    allowed_domains: list[str]


def verify_password(plain: str, hashed: str) -> bool:
    return pwd_context.verify(plain, hashed)


def authenticate_user(username: str, password: str) -> Optional[dict]:
    user = USERS_DB.get(username)
    if not user or not verify_password(password, user["hashed_password"]):
        return None
    return user


def create_access_token(data: dict, expires_delta: Optional[timedelta] = None) -> str:
    to_encode = data.copy()
    expire = datetime.utcnow() + (expires_delta or timedelta(minutes=TOKEN_EXPIRE_MINUTES))
    to_encode.update({"exp": expire})
    return jwt.encode(to_encode, JWT_SECRET, algorithm=ALGORITHM)


async def get_current_user(token: str = Depends(oauth2_scheme)) -> User:
    credentials_exception = HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Invalid or expired token",
        headers={"WWW-Authenticate": "Bearer"},
    )
    try:
        payload = jwt.decode(token, JWT_SECRET, algorithms=[ALGORITHM])
        username: str = payload.get("sub")
        if username is None:
            raise credentials_exception
        token_data = TokenData(
            username=username,
            roles=payload.get("roles", []),
            allowed_domains=payload.get("allowed_domains", []),
        )
    except JWTError:
        raise credentials_exception

    return User(
        username=token_data.username,
        roles=token_data.roles,
        allowed_domains=token_data.allowed_domains,
    )


def require_domain(domain: str):
    """Dependency: raises 403 if user doesn't have access to the requested domain."""
    async def checker(current_user: User = Depends(get_current_user)):
        if "admin" in current_user.roles:
            return current_user
        if domain not in current_user.allowed_domains:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"Access to domain '{domain}' not authorized for your account",
            )
        return current_user
    return checker
