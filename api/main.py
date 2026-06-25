"""
FastAPI service — REST interface over the lakehouse.
JWT auth, row-level security, Prometheus metrics.
"""
from fastapi import FastAPI, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.security import OAuth2PasswordRequestForm
from prometheus_fastapi_instrumentator import Instrumentator

from auth import authenticate_user, create_access_token, get_current_user, Token, User
from routers import datasets, quality, lineage

app = FastAPI(
    title="AI Data Lakehouse API",
    description="REST API for the AI Data Lakehouse with Autonomous Quality Governance",
    version="1.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Prometheus metrics at /metrics
Instrumentator().instrument(app).expose(app)

app.include_router(datasets.router, prefix="/datasets", tags=["Datasets"])
app.include_router(quality.router, prefix="/quality", tags=["Data Quality"])
app.include_router(lineage.router, prefix="/lineage", tags=["Lineage"])


@app.post("/auth/token", response_model=Token)
async def login(form_data: OAuth2PasswordRequestForm = Depends()):
    from fastapi import HTTPException, status
    user = authenticate_user(form_data.username, form_data.password)
    if not user:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Incorrect username or password",
            headers={"WWW-Authenticate": "Bearer"},
        )
    token = create_access_token({
        "sub": user["username"],
        "roles": user["roles"],
        "allowed_domains": user["allowed_domains"],
    })
    return Token(access_token=token, token_type="bearer", expires_in=3600)


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/me", response_model=User)
async def read_me(current_user: User = Depends(get_current_user)):
    return current_user
