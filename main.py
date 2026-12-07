import asyncio
import json
import os
import re
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set

import httpx
import jwt
from cryptography.hazmat.primitives import serialization
from fastapi import (
    Depends,
    FastAPI,
    File,
    Form,
    Header,
    HTTPException,
    UploadFile,
    WebSocket,
    status,
)
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse
from jwt import PyJWKClient
from pydantic import BaseModel, Field
from supabase import Client, create_client

# ==============================================================================
# 1. CONFIGURATION & CLÉS API
# ==============================================================================
CLERK_PUBLISHABLE_KEY = os.getenv(
    "CLERK_PUBLISHABLE_KEY",
    "pk_test_ZnJhbmstZm94aG91bmQtNDQyMC5jbGVyay5hY2NvdW50cy5kZXYk",
)
CLERK_SECRET_KEY = os.getenv(
    "CLERK_SECRET_KEY",
    "sk_test_fSGDwQ4I3UXfW5uhcCZeP1KhozoK03D1ZJUx7SJKSJ",
)
CLERK_FRONTEND_API = os.getenv(
    "CLERK_FRONTEND_API",
    "https://frank-foxhound-4420.clerk.accounts.dev",
)
CLERK_BACKEND_API = os.getenv(
    "CLERK_BACKEND_API",
    "https://api.clerk.com",
)
CLERK_JWKS_URL = os.getenv(
    "CLERK_JWKS_URL",
    f"{CLERK_FRONTEND_API.rstrip('/')}/.well-known/jwks.json",
)
CLERK_PUBLIC_PEM = os.getenv(
    "CLERK_PUBLIC_PEM",
    """-----BEGIN PUBLIC KEY-----
MIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEAxGp3TwNcJdlGVz+U24s+
57fSCG1vqKLf1rVXFjkYHRpJAMeC3kY+r6H7wViafayGsLN7I+JKO3ILxfBdUB/K
VphoSvqJdwywIGmBtX3Ck1KFgMeT8iALW4I4TZREeBF6c/QHagQgTaugML4fHDYY
wnAXyex72sRsyNOr6J81WjG7vMcaOqsVeJ/45KWAzu1lSSi3A4Wqwrp0jUrOT5qX
m6FCeikckOgElnTU/Tnv7/LHDnK8Q3MEEg81c6Tljyr7+NbircBGAIrWFTZp71gB
BWG1MJqtqJDX2XkYUDglpPLPKHSr4SrjZW3OONyS6pdgwRccSheCIWPAkNPZ4z5B
GLdwjTeJ815dqsOI4DCgHcsuZrsAJOzYBWJfb21mTcRKsRw+OZHEdOjdtbCueMCc
TOY2CuAerah2BomFdxLXhGVji0n7sqtZ4APw/nkrm0xauxyYq9Ck5BOz59LLSfn1
f1uu5zeUTh0DEe+zAxqdpLgvjO5ioNSjeTEGGOVsU1w5AgMBAAE=
-----END PUBLIC KEY-----""",
)

ADMIN_EMAILS: Set[str] = {
    e.strip().lower()
    for e in os.getenv("ADMIN_EMAILS", "fbaleh9@gmail.com").split(",")
    if e.strip()
}

SUPABASE_URL = os.getenv(
    "SUPABASE_URL",
    "https://xvoyebbeljgaubtyghxv.supabase.co",
)
SUPABASE_ANON_KEY = os.getenv(
    "SUPABASE_ANON_KEY",
    "sb_publishable_Z5cVhumIv4RiB6mVBzn8hg_03ZGhBi2",
)
SUPABASE_SERVICE_ROLE_KEY = os.getenv(
    "SUPABASE_SERVICE_ROLE_KEY",
    "sb_secret_GfNF-elqH8ja92__xJoWqA_G-RoGxLe",
)

STORAGE_BUCKET = os.getenv("VEHICLE_PHOTOS_BUCKET", "vehicle-photos")
MAX_PHOTOS_PER_VEHICLE = 10
MAX_PHOTO_BYTES = 8 * 1024 * 1024
ALLOWED_IMAGE_TYPES = {
    "image/jpeg": ".jpg",
    "image/jpg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
}

# ==============================================================================
# 2. INITIALISATION FASTAPI, SUPABASE & WEBSOCKETS (DÉMARRAGE SÉCURISÉ)
# ==============================================================================
app = FastAPI(
    title="Balex Vente — SaaS Courtage Automobile de Luxe",
    version="1.3.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def build_supabase_client() -> Client:
    return create_client(SUPABASE_URL, SUPABASE_SERVICE_ROLE_KEY)


supabase_admin: Client = build_supabase_client()

try:
    jwks_client: Optional[PyJWKClient] = PyJWKClient(CLERK_JWKS_URL, timeout=10)
except Exception:
    jwks_client = None

try:
    rsa_public_key = serialization.load_pem_public_key(CLERK_PUBLIC_PEM.encode("utf-8"))
except Exception:
    rsa_public_key = None


class ConnectionManager:
    def __init__(self) -> None:
        self.rooms: Dict[str, List[tuple[WebSocket, Dict[str, Any]]]] = {}
        self.global_clients: List[tuple[WebSocket, Dict[str, Any]]] = []
        self._lock = asyncio.Lock()

    async def connect_room(self, negotiation_id: str, ws: WebSocket, user: Dict[str, Any]) -> None:
        await ws.accept()
        async with self._lock:
            self.rooms.setdefault(negotiation_id, []).append((ws, user))

    async def disconnect_room(self, negotiation_id: str, ws: WebSocket) -> None:
        async with self._lock:
            if negotiation_id in self.rooms:
                self.rooms[negotiation_id] = [
                    (w, u) for (w, u) in self.rooms[negotiation_id] if w is not ws
                ]
                if not self.rooms[negotiation_id]:
                    del self.rooms[negotiation_id]

    async def broadcast_room(self, negotiation_id: str, payload: Dict[str, Any]) -> None:
        async with self._lock:
            targets = list(self.rooms.get(negotiation_id, []))
        dead: List[WebSocket] = []
        encoded = json.dumps(payload, default=str)
        for ws, _ in targets:
            try:
                await ws.send_text(encoded)
            except Exception:
                dead.append(ws)
        for ws in dead:
            await self.disconnect_room(negotiation_id, ws)

    async def connect_global(self, ws: WebSocket, user: Dict[str, Any]) -> None:
        await ws.accept()
        async with self._lock:
            self.global_clients.append((ws, user))

    async def disconnect_global(self, ws: WebSocket) -> None:
        async with self._lock:
            self.global_clients = [(w, u) for (w, u) in self.global_clients if w is not ws]

    async def broadcast_global(self, payload: Dict[str, Any]) -> None:
        async with self._lock:
            targets = list(self.global_clients)
        dead: List[WebSocket] = []
        encoded = json.dumps(payload, default=str)
        for ws, _ in targets:
            try:
                await ws.send_text(encoded)
            except Exception:
                dead.append(ws)
        for ws in dead:
            await self.disconnect_global(ws)


ws_manager = ConnectionManager()


# ==============================================================================
# 3. AUTHENTIFICATION CLERK & SYNCHRONISATION PROFIL SUPABASE
# ==============================================================================
async def fetch_clerk_user_details(clerk_user_id: str) -> Dict[str, Any]:
    url = f"{CLERK_BACKEND_API.rstrip('/')}/v1/users/{clerk_user_id}"
    headers = {"Authorization": f"Bearer {CLERK_SECRET_KEY}"}
    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            resp = await client.get(url, headers=headers)
            if resp.status_code == 200:
                return resp.json()
    except Exception:
        pass
    return {}


def verify_clerk_jwt_token(token: str) -> Dict[str, Any]:
    if not token or token.count(".") != 2:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Token d'authentification invalide ou manquant.",
        )

    decode_options = {
        "verify_signature": True,
        "verify_exp": True,
        "verify_nbf": True,
        "verify_iat": True,
        "verify_aud": False,
    }

    if jwks_client is not None:
        try:
            signing_key = jwks_client.get_signing_key_from_jwt(token)
            return jwt.decode(
                token,
                signing_key.key,
                algorithms=["RS256"],
                leeway=20,
                options=decode_options,
            )
        except Exception:
            pass

    if rsa_public_key is not None:
        try:
            return jwt.decode(
                token,
                rsa_public_key,
                algorithms=["RS256"],
                leeway=20,
                options=decode_options,
            )
        except jwt.ExpiredSignatureError:
            raise HTTPException(status_code=401, detail="Session expirée. Reconnecte-toi.")
        except jwt.InvalidTokenError as exc:
            raise HTTPException(status_code=401, detail=f"Token Clerk rejeté : {exc}")

    raise HTTPException(status_code=401, detail="Impossible de vérifier le token Clerk.")


async def resolve_authenticated_user(token: str) -> Dict[str, Any]:
    claims = verify_clerk_jwt_token(token)
    clerk_user_id = claims.get("sub")
    if not clerk_user_id:
        raise HTTPException(status_code=401, detail="Identifiant utilisateur absent.")

    email = (
        claims.get("email")
        or claims.get("primary_email")
        or (
            claims.get("email_addresses")[0]
            if isinstance(claims.get("email_addresses"), list) and claims.get("email_addresses")
            else ""
        )
        or ""
    ).strip().lower()

    full_name = (
        claims.get("full_name")
        or claims.get("name")
        or " ".join(filter(None, [claims.get("first_name"), claims.get("last_name")])).strip()
    )

    pub_meta = claims.get("public_metadata") or claims.get("metadata") or {}
    claimed_role = str(pub_meta.get("role", "")).lower().strip()

    all_emails: Set[str] = {email} if email else set()
    if not email or not full_name or (all_emails & ADMIN_EMAILS) == set():
        clerk_user = await fetch_clerk_user_details(clerk_user_id)
        if clerk_user:
            emails = clerk_user.get("email_addresses") or []
            primary_id = clerk_user.get("primary_email_address_id")
            for e_obj in emails:
                addr = (e_obj.get("email_address") or "").strip().lower()
                if addr:
                    all_emails.add(addr)
                    if e_obj.get("id") == primary_id:
                        email = addr
            if not email and emails:
                email = (emails[0].get("email_address") or "").strip().lower()
            fn = clerk_user.get("first_name") or ""
            ln = clerk_user.get("last_name") or ""
            if f"{fn} {ln}".strip():
                full_name = f"{fn} {ln}".strip()
            c_pub = clerk_user.get("public_metadata") or {}
            if c_pub.get("role"):
                claimed_role = str(c_pub.get("role")).lower().strip()

    existing_res = (
        supabase_admin.table("profiles")
        .select("*")
        .eq("clerk_user_id", clerk_user_id)
        .limit(1)
        .execute()
    )
    existing_profile = existing_res.data[0] if existing_res.data else None

    if (all_emails & ADMIN_EMAILS) or claimed_role == "admin":
        role = "admin"
    elif existing_profile and existing_profile.get("role") in ("admin", "seller", "buyer"):
        role = existing_profile["role"]
    elif claimed_role in ("seller", "buyer"):
        role = claimed_role
    else:
        role = "buyer"

    profile_payload = {
        "clerk_user_id": clerk_user_id,
        "email": email
        or (
            existing_profile.get("email")
            if existing_profile
            else f"{clerk_user_id}@clerk.local"
        ),
        "full_name": full_name
        or (existing_profile.get("full_name") if existing_profile else "Membre Balex"),
        "role": role,
        "wilaya": existing_profile.get("wilaya") if existing_profile else "Alger",
    }

    upserted = (
        supabase_admin.table("profiles")
        .upsert(profile_payload, on_conflict="clerk_user_id")
        .execute()
    )
    return upserted.data[0] if upserted.data else profile_payload


async def get_current_user(
    authorization: Optional[str] = Header(default=None),
    x_clerk_token: Optional[str] = Header(default=None),
) -> Dict[str, Any]:
    token = ""
    if authorization and authorization.lower().startswith("bearer "):
        token = authorization.split(" ", 1)[1].strip()
    elif x_clerk_token:
        token = x_clerk_token.strip()

    if not token:
        raise HTTPException(status_code=401, detail="Authentification requise.")
    return await resolve_authenticated_user(token)


def require_admin(user: Dict[str, Any] = Depends(get_current_user)) -> Dict[str, Any]:
    if user.get("role") != "admin":
        raise HTTPException(status_code=403, detail="Accès réservé à l'Administrateur.")
    return user


# ==============================================================================
# 4. MODÈLES & COURTAGE OPAQUE
# ==============================================================================
class ProfileUpdateRequest(BaseModel):
    full_name: Optional[str] = Field(default=None, max_length=120)
    wilaya: Optional[str] = Field(default=None, max_length=60)
    phone: Optional[str] = Field(default=None, max_length=30)
    preferred_role: Optional[str] = Field(default=None)


class AdminVehicleReviewRequest(BaseModel):
    margin_dzd: int = Field(..., ge=0, le=500_000_000)
    status: str = Field(default="published")


class NegotiationStartRequest(BaseModel):
    vehicle_id: str
    initial_message: Optional[str] = Field(default=None, max_length=1500)


class MessageCreateRequest(BaseModel):
    content: str = Field(..., min_length=1, max_length=2000)


class UnlockMeetingRequest(BaseModel):
    agreed_price_dzd: Optional[int] = Field(default=None, ge=100_000, le=1_000_000_000)


def sanitize_text(text: str) -> str:
    return re.sub(r"<[^>]*?>", "", text or "").strip()


def format_vehicle_for_user(
    vehicle: Dict[str, Any], photos: List[Dict[str, Any]], user: Dict[str, Any]
) -> Dict[str, Any]:
    role = user.get("role", "buyer")
    is_owner = vehicle.get("seller_clerk_id") == user.get("clerk_user_id")

    net_price = int(vehicle.get("net_price_dzd") or 0)
    margin = int(vehicle.get("margin_dzd") or 0)
    public_price = int(vehicle.get("public_price_dzd") or (net_price + margin))

    item: Dict[str, Any] = {
        "id": vehicle["id"],
        "seller_clerk_id": vehicle["seller_clerk_id"],
        "brand": vehicle["brand"],
        "model": vehicle["model"],
        "trim": vehicle.get("trim") or "",
        "year": int(vehicle["year"]),
        "mileage_km": int(vehicle["mileage_km"]),
        "fuel_type": vehicle.get("fuel_type") or "Essence",
        "transmission": vehicle.get("transmission") or "Automatique",
        "wilaya": vehicle["wilaya"],
        "description": vehicle.get("description") or "",
        "status": vehicle["status"],
        "created_at": vehicle.get("created_at"),
        "public_price_dzd": public_price,
        "photos": sorted(photos, key=lambda p: p.get("position", 1)),
    }

    if is_owner or role == "admin":
        item["net_price_dzd"] = net_price
    if role == "admin":
        item["margin_dzd"] = margin

    return item


def get_photos_map(vehicle_ids: List[str]) -> Dict[str, List[Dict[str, Any]]]:
    if not vehicle_ids:
        return {}
    res = (
        supabase_admin.table("vehicle_photos")
        .select("*")
        .in_("vehicle_id", vehicle_ids)
        .order("position")
        .execute()
    )
    grouped: Dict[str, List[Dict[str, Any]]] = {vid: [] for vid in vehicle_ids}
    for row in res.data or []:
        grouped.setdefault(row["vehicle_id"], []).append(row)
    return grouped


# ==============================================================================
# 5. ROUTES API REST
# ==============================================================================
@app.get("/health")
async def health_check() -> Dict[str, Any]:
    return {
        "status": "ok",
        "service": "Balex Vente SaaS",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/api/me")
async def get_me(user: Dict[str, Any] = Depends(get_current_user)) -> Dict[str, Any]:
    return {"user": user}


@app.patch("/api/me")
async def update_me(
    payload: ProfileUpdateRequest,
    user: Dict[str, Any] = Depends(get_current_user),
) -> Dict[str, Any]:
    updates: Dict[str, Any] = {}
    if payload.full_name is not None:
        updates["full_name"] = sanitize_text(payload.full_name)
    if payload.wilaya is not None:
        updates["wilaya"] = sanitize_text(payload.wilaya)
    if payload.phone is not None:
        updates["phone"] = sanitize_text(payload.phone)
    if payload.preferred_role in ("seller", "buyer") and user.get("role") != "admin":
        updates["role"] = payload.preferred_role

    if not updates:
        return {"user": user}

    res = (
        supabase_admin.table("profiles")
        .update(updates)
        .eq("clerk_user_id", user["clerk_user_id"])
        .execute()
    )
    return {"user": res.data[0] if res.data else {**user, **updates}}


@app.get("/api/vehicles")
async def list_vehicles(user: Dict[str, Any] = Depends(get_current_user)) -> Dict[str, Any]:
    role = user.get("role", "buyer")
    uid = user["clerk_user_id"]

    if role == "admin":
        v_res = (
            supabase_admin.table("vehicles").select("*").order("created_at", desc=True).execute()
        )
        rows = v_res.data or []
    elif role == "seller":
        pub_res = (
            supabase_admin.table("vehicles")
            .select("*")
            .in_("status", ["published", "negotiating", "meeting_unlocked"])
            .order("created_at", desc=True)
            .execute()
        )
        own_res = (
            supabase_admin.table("vehicles")
            .select("*")
            .eq("seller_clerk_id", uid)
            .order("created_at", desc=True)
            .execute()
        )
        by_id = {r["id"]: r for r in (pub_res.data or [])}
        for r in own_res.data or []:
            by_id[r["id"]] = r
        rows = list(by_id.values())
        rows.sort(key=lambda x: x.get("created_at") or "", reverse=True)
    else:
        v_res = (
            supabase_admin.table("vehicles")
            .select("*")
            .in_("status", ["published", "negotiating", "meeting_unlocked"])
            .order("created_at", desc=True)
            .execute()
        )
        rows = v_res.data or []

    photos_map = get_photos_map([r["id"] for r in rows])
    return {
        "vehicles": [
            format_vehicle_for_user(r, photos_map.get(r["id"], []), user) for r in rows
        ]
    }


@app.post("/api/vehicles", status_code=status.HTTP_201_CREATED)
async def create_vehicle(
    brand: str = Form(...),
    model: str = Form(...),
    trim: str = Form(""),
    year: int = Form(...),
    mileage_km: int = Form(...),
    fuel_type: str = Form("Essence"),
    transmission: str = Form("Automatique"),
    wilaya: str = Form(...),
    net_price_dzd: int = Form(...),
    description: str = Form(""),
    photos: List[UploadFile] = File(default=[]),
    user: Dict[str, Any] = Depends(get_current_user),
) -> Dict[str, Any]:
    if year < 1980 or year > 2027:
        raise HTTPException(status_code=400, detail="Année du véhicule invalide.")
    if mileage_km < 0 or mileage_km > 2_000_000:
        raise HTTPException(status_code=400, detail="Kilométrage invalide.")
    if net_price_dzd < 500_000 or net_price_dzd > 1_000_000_000:
        raise HTTPException(status_code=400, detail="Prix net hors limites autorisées.")

    valid_files = [f for f in photos if f and f.filename]
    if len(valid_files) > MAX_PHOTOS_PER_VEHICLE:
        raise HTTPException(
            status_code=400,
            detail=f"Maximum {MAX_PHOTOS_PER_VEHICLE} photos HD autorisées.",
        )

    try:
        if user.get("role") == "buyer":
            supabase_admin.table("profiles").update({"role": "seller"}).eq(
                "clerk_user_id", user["clerk_user_id"]
            ).execute()
            user["role"] = "seller"

        vehicle_id = str(uuid.uuid4())
        vehicle_record = {
            "id": vehicle_id,
            "seller_clerk_id": user["clerk_user_id"],
            "brand": sanitize_text(brand),
            "model": sanitize_text(model),
            "trim": sanitize_text(trim),
            "year": int(year),
            "mileage_km": int(mileage_km),
            "fuel_type": sanitize_text(fuel_type),
            "transmission": sanitize_text(transmission),
            "wilaya": sanitize_text(wilaya),
            "description": sanitize_text(description),
            "net_price_dzd": int(net_price_dzd),
            "margin_dzd": 0,
            "status": "pending_review",
        }

        v_insert = supabase_admin.table("vehicles").insert(vehicle_record).execute()
        if not v_insert.data:
            raise HTTPException(
                status_code=500,
                detail="Insertion refusée par Supabase (vérifie la table public.vehicles).",
            )
        created_vehicle = v_insert.data[0]

        if valid_files:
            try:
                existing_buckets = [b.name for b in supabase_admin.storage.list_buckets()]
                if STORAGE_BUCKET not in existing_buckets:
                    supabase_admin.storage.create_bucket(STORAGE_BUCKET, options={"public": True})
            except Exception:
                pass

        uploaded_photos: List[Dict[str, Any]] = []
        for idx, upload in enumerate(valid_files, start=1):
            content_type = (upload.content_type or "image/jpeg").lower()
            if content_type not in ALLOWED_IMAGE_TYPES:
                raise HTTPException(
                    status_code=400,
                    detail=f"Format non supporté ({content_type}). Utilisez JPG, PNG ou WEBP.",
                )
            file_bytes = await upload.read()
            if len(file_bytes) == 0 or len(file_bytes) > MAX_PHOTO_BYTES:
                raise HTTPException(
                    status_code=400,
                    detail=f"Photo #{idx} trop volumineuse (max 8 Mo).",
                )

            ext = ALLOWED_IMAGE_TYPES[content_type]
            storage_path = (
                f"{user['clerk_user_id']}/{vehicle_id}/photo_{idx:02d}_{uuid.uuid4().hex[:8]}{ext}"
            )

            supabase_admin.storage.from_(STORAGE_BUCKET).upload(
                path=storage_path,
                file=file_bytes,
                file_options={"content-type": content_type},
            )
            public_url = supabase_admin.storage.from_(STORAGE_BUCKET).get_public_url(storage_path)

            photo_row = {
                "vehicle_id": vehicle_id,
                "storage_path": storage_path,
                "public_url": public_url,
                "position": idx,
            }
            p_res = supabase_admin.table("vehicle_photos").insert(photo_row).execute()
            if p_res.data:
                uploaded_photos.append(p_res.data[0])

        await ws_manager.broadcast_global(
            {"type": "vehicle_submitted", "vehicle_id": vehicle_id, "status": "pending_review"}
        )

        return {"vehicle": format_vehicle_for_user(created_vehicle, uploaded_photos, user)}
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(
            status_code=500,
            detail=f"Erreur Supabase : {str(exc)}",
        )


@app.patch("/api/admin/vehicles/{vehicle_id}/review")
async def admin_review_vehicle(
    vehicle_id: str,
    payload: AdminVehicleReviewRequest,
    admin: Dict[str, Any] = Depends(require_admin),
) -> Dict[str, Any]:
    allowed_statuses = {"pending_review", "published", "negotiating", "meeting_unlocked", "sold"}
    if payload.status not in allowed_statuses:
        raise HTTPException(status_code=400, detail="Statut invalide.")

    existing = (
        supabase_admin.table("vehicles").select("*").eq("id", vehicle_id).limit(1).execute()
    )
    if not existing.data:
        raise HTTPException(status_code=404, detail="Véhicule introuvable.")

    updated_res = (
        supabase_admin.table("vehicles")
        .update({"margin_dzd": int(payload.margin_dzd), "status": payload.status})
        .eq("id", vehicle_id)
        .execute()
    )
    updated_vehicle = updated_res.data[0]
    photos = get_photos_map([vehicle_id]).get(vehicle_id, [])

    await ws_manager.broadcast_global(
        {
            "type": "vehicle_updated",
            "vehicle_id": vehicle_id,
            "status": updated_vehicle["status"],
            "public_price_dzd": updated_vehicle.get("public_price_dzd"),
        }
    )

    return {"vehicle": format_vehicle_for_user(updated_vehicle, photos, admin)}


@app.get("/api/negotiations")
async def list_negotiations(user: Dict[str, Any] = Depends(get_current_user)) -> Dict[str, Any]:
    role = user.get("role", "buyer")
    uid = user["clerk_user_id"]

    if role == "admin":
        n_res = (
            supabase_admin.table("negotiations").select("*").order("created_at", desc=True).execute()
        )
        negs = n_res.data or []
    elif role == "buyer":
        n_res = (
            supabase_admin.table("negotiations")
            .select("*")
            .eq("buyer_clerk_id", uid)
            .order("created_at", desc=True)
            .execute()
        )
        negs = n_res.data or []
    else:
        n_res = (
            supabase_admin.table("negotiations")
            .select("*")
            .eq("seller_clerk_id", uid)
            .eq("meeting_unlocked", True)
            .order("created_at", desc=True)
            .execute()
        )
        negs = n_res.data or []

    vehicle_ids = list({n["vehicle_id"] for n in negs})
    v_map: Dict[str, Dict[str, Any]] = {}
    if vehicle_ids:
        v_res = supabase_admin.table("vehicles").select("*").in_("id", vehicle_ids).execute()
        for v in v_res.data or []:
            v_map[v["id"]] = v

    enriched = []
    for n in negs:
        v = v_map.get(n["vehicle_id"], {})
        enriched.append(
            {
                **n,
                "vehicle_label": f"{v.get('brand', '')} {v.get('model', '')} ({v.get('year', '')})".strip(),
                "wilaya": v.get("wilaya", ""),
                "public_price_dzd": v.get("public_price_dzd", 0),
                "net_price_dzd": v.get("net_price_dzd", 0) if role in ("admin", "seller") else None,
                "margin_dzd": v.get("margin_dzd", 0) if role == "admin" else None,
            }
        )

    return {"negotiations": enriched}


@app.post("/api/negotiations/start")
async def start_negotiation(
    payload: NegotiationStartRequest,
    user: Dict[str, Any] = Depends(get_current_user),
) -> Dict[str, Any]:
    v_res = (
        supabase_admin.table("vehicles").select("*").eq("id", payload.vehicle_id).limit(1).execute()
    )
    if not v_res.data:
        raise HTTPException(status_code=404, detail="Véhicule introuvable.")
    vehicle = v_res.data[0]

    existing = (
        supabase_admin.table("negotiations")
        .select("*")
        .eq("vehicle_id", payload.vehicle_id)
        .eq("buyer_clerk_id", user["clerk_user_id"])
        .limit(1)
        .execute()
    )

    if existing.data:
        neg = existing.data[0]
    else:
        neg_record = {
            "id": str(uuid.uuid4()),
            "vehicle_id": payload.vehicle_id,
            "buyer_clerk_id": user["clerk_user_id"],
            "seller_clerk_id": vehicle["seller_clerk_id"],
            "room_type": "admin_buyer_filtered",
            "meeting_unlocked": False,
        }
        ins = supabase_admin.table("negotiations").insert(neg_record).execute()
        neg = ins.data[0]
        if vehicle.get("status") == "published":
            supabase_admin.table("vehicles").update({"status": "negotiating"}).eq(
                "id", payload.vehicle_id
            ).execute()

    if payload.initial_message and sanitize_text(payload.initial_message):
        msg_row = {
            "id": str(uuid.uuid4()),
            "negotiation_id": neg["id"],
            "sender_clerk_id": user["clerk_user_id"],
            "sender_role": "buyer" if user.get("role") != "admin" else "admin",
            "sender_alias": "Acheteur Vérifié" if user.get("role") != "admin" else "Courtier Balex",
            "content": sanitize_text(payload.initial_message),
        }
        m_ins = supabase_admin.table("messages").insert(msg_row).execute()
        if m_ins.data:
            await ws_manager.broadcast_room(
                neg["id"], {"type": "new_message", "message": m_ins.data[0]}
            )

    return {"negotiation": neg}


@app.get("/api/negotiations/{negotiation_id}/messages")
async def get_negotiation_messages(
    negotiation_id: str,
    user: Dict[str, Any] = Depends(get_current_user),
) -> Dict[str, Any]:
    neg_res = (
        supabase_admin.table("negotiations").select("*").eq("id", negotiation_id).limit(1).execute()
    )
    if not neg_res.data:
        raise HTTPException(status_code=404, detail="Salon introuvable.")
    neg = neg_res.data[0]

    role = user.get("role", "buyer")
    uid = user["clerk_user_id"]
    is_admin = role == "admin"
    is_buyer = uid == neg["buyer_clerk_id"]
    is_seller_unlocked = uid == neg["seller_clerk_id"] and bool(neg.get("meeting_unlocked"))

    if not (is_admin or is_buyer or is_seller_unlocked):
        raise HTTPException(status_code=403, detail="Accès refusé à ce salon.")

    msgs = (
        supabase_admin.table("messages")
        .select("*")
        .eq("negotiation_id", negotiation_id)
        .order("created_at")
        .execute()
    )
    return {"negotiation": neg, "messages": msgs.data or []}


@app.post("/api/negotiations/{negotiation_id}/messages")
async def post_negotiation_message(
    negotiation_id: str,
    payload: MessageCreateRequest,
    user: Dict[str, Any] = Depends(get_current_user),
) -> Dict[str, Any]:
    clean_content = sanitize_text(payload.content)
    if not clean_content:
        raise HTTPException(status_code=400, detail="Message vide.")

    neg_res = (
        supabase_admin.table("negotiations").select("*").eq("id", negotiation_id).limit(1).execute()
    )
    if not neg_res.data:
        raise HTTPException(status_code=404, detail="Négociation introuvable.")
    neg = neg_res.data[0]

    role = user.get("role", "buyer")
    uid = user["clerk_user_id"]
    is_admin = role == "admin"
    is_buyer = uid == neg["buyer_clerk_id"]
    is_seller_unlocked = uid == neg["seller_clerk_id"] and bool(neg.get("meeting_unlocked"))

    if not (is_admin or is_buyer or is_seller_unlocked):
        raise HTTPException(status_code=403, detail="Non autorisé.")

    if is_admin:
        sender_role = "admin"
        sender_alias = (
            "Courtier Balex (Superviseur)" if neg.get("meeting_unlocked") else "Courtier Balex"
        )
    elif is_buyer:
        sender_role = "buyer"
        sender_alias = "Acheteur"
    else:
        sender_role = "seller"
        sender_alias = "Vendeur"

    msg_row = {
        "id": str(uuid.uuid4()),
        "negotiation_id": negotiation_id,
        "sender_clerk_id": uid,
        "sender_role": sender_role,
        "sender_alias": sender_alias,
        "content": clean_content,
    }
    ins = supabase_admin.table("messages").insert(msg_row).execute()
    created_msg = ins.data[0] if ins.data else msg_row

    await ws_manager.broadcast_room(negotiation_id, {"type": "new_message", "message": created_msg})
    return {"message": created_msg}


@app.post("/api/negotiations/{negotiation_id}/unlock-meeting")
async def unlock_meeting(
    negotiation_id: str,
    payload: UnlockMeetingRequest,
    admin: Dict[str, Any] = Depends(require_admin),
) -> Dict[str, Any]:
    neg_res = (
        supabase_admin.table("negotiations").select("*").eq("id", negotiation_id).limit(1).execute()
    )
    if not neg_res.data:
        raise HTTPException(status_code=404, detail="Négociation introuvable.")
    neg = neg_res.data[0]

    v_res = (
        supabase_admin.table("vehicles").select("*").eq("id", neg["vehicle_id"]).limit(1).execute()
    )
    vehicle = v_res.data[0] if v_res.data else {}

    agreed_price = payload.agreed_price_dzd or int(vehicle.get("public_price_dzd") or 0)
    net_price = int(vehicle.get("net_price_dzd") or 0)
    commission = max(0, agreed_price - net_price)
    now_iso = datetime.now(timezone.utc).isoformat()

    updated_neg_res = (
        supabase_admin.table("negotiations")
        .update(
            {
                "room_type": "tripartite_meeting",
                "meeting_unlocked": True,
                "agreed_price_dzd": agreed_price,
                "unlocked_at": now_iso,
            }
        )
        .eq("id", negotiation_id)
        .execute()
    )
    updated_neg = updated_neg_res.data[0]

    if vehicle.get("id"):
        supabase_admin.table("vehicles").update({"status": "meeting_unlocked"}).eq(
            "id", vehicle["id"]
        ).execute()

    summary_text = (
        f"BASCULE « SE RENCONTRER » ACTIVÉE — Salon Tripartite Sécurisé ouvert "
        f"(Vendeur + Acheteur + Courtier Balex en mode superviseur). "
        f"Véhicule : {vehicle.get('brand', '')} {vehicle.get('model', '')} ({vehicle.get('year', '')}) | "
        f"Prix convenu : {agreed_price:,} DZD | Commission courtage sécurisée : {commission:,} DZD."
    ).replace(",", " ")

    sys_msg = {
        "id": str(uuid.uuid4()),
        "negotiation_id": negotiation_id,
        "sender_clerk_id": admin["clerk_user_id"],
        "sender_role": "system",
        "sender_alias": "Algorithme Balex",
        "content": summary_text,
    }
    m_ins = supabase_admin.table("messages").insert(sys_msg).execute()
    created_sys_msg = m_ins.data[0] if m_ins.data else sys_msg

    event_payload = {
        "type": "meeting_unlocked",
        "negotiation": updated_neg,
        "message": created_sys_msg,
        "summary": {
            "vehicle": f"{vehicle.get('brand', '')} {vehicle.get('model', '')} ({vehicle.get('year', '')})",
            "wilaya": vehicle.get("wilaya", ""),
            "agreed_price_dzd": agreed_price,
            "commission_dzd": commission,
            "supervisor_mode": True,
        },
    }

    await ws_manager.broadcast_room(negotiation_id, event_payload)
    await ws_manager.broadcast_global(
        {"type": "vehicle_updated", "vehicle_id": vehicle.get("id"), "status": "meeting_unlocked"}
    )

    return event_payload


# ==============================================================================
# 6. WEBSOCKETS TEMPS RÉEL
# ==============================================================================
@app.websocket("/ws/global")
async def websocket_global(websocket: WebSocket, token: str = "") -> None:
    try:
        user = await resolve_authenticated_user(token)
    except HTTPException:
        await websocket.close(code=4001)
        return

    await ws_manager.connect_global(websocket, user)
    try:
        while True:
            raw = await websocket.receive_text()
            if raw == "ping":
                await websocket.send_text("pong")
    except Exception:
        await ws_manager.disconnect_global(websocket)


@app.websocket("/ws/negotiations/{negotiation_id}")
async def websocket_negotiation(
    websocket: WebSocket, negotiation_id: str, token: str = ""
) -> None:
    try:
        user = await resolve_authenticated_user(token)
    except HTTPException:
        await websocket.close(code=4001)
        return

    neg_res = (
        supabase_admin.table("negotiations").select("*").eq("id", negotiation_id).limit(1).execute()
    )
    if not neg_res.data:
        await websocket.close(code=4004)
        return
    neg = neg_res.data[0]

    role = user.get("role", "buyer")
    uid = user["clerk_user_id"]
    allowed = (
        role == "admin"
        or uid == neg["buyer_clerk_id"]
        or (uid == neg["seller_clerk_id"] and bool(neg.get("meeting_unlocked")))
    )
    if not allowed:
        await websocket.close(code=4003)
        return

    await ws_manager.connect_room(negotiation_id, websocket, user)
    try:
        while True:
            raw = await websocket.receive_text()
            if raw == "ping":
                await websocket.send_text("pong")
                continue
            try:
                data = json.loads(raw)
            except Exception:
                continue

            if data.get("type") == "chat_message":
                content = sanitize_text(str(data.get("content", "")))
                if not content:
                    continue
                cur_res = (
                    supabase_admin.table("negotiations")
                    .select("*")
                    .eq("id", negotiation_id)
                    .limit(1)
                    .execute()
                )
                cur_neg = cur_res.data[0] if cur_res.data else neg
                can_send = (
                    role == "admin"
                    or uid == cur_neg["buyer_clerk_id"]
                    or (uid == cur_neg["seller_clerk_id"] and bool(cur_neg.get("meeting_unlocked")))
                )
                if not can_send:
                    continue

                if role == "admin":
                    s_role = "admin"
                    s_alias = (
                        "Courtier Balex (Superviseur)"
                        if cur_neg.get("meeting_unlocked")
                        else "Courtier Balex"
                    )
                elif uid == cur_neg["buyer_clerk_id"]:
                    s_role = "buyer"
                    s_alias = "Acheteur"
                else:
                    s_role = "seller"
                    s_alias = "Vendeur"

                msg_row = {
                    "id": str(uuid.uuid4()),
                    "negotiation_id": negotiation_id,
                    "sender_clerk_id": uid,
                    "sender_role": s_role,
                    "sender_alias": s_alias,
                    "content": content,
                }
                ins = supabase_admin.table("messages").insert(msg_row).execute()
                saved = ins.data[0] if ins.data else msg_row
                await ws_manager.broadcast_room(
                    negotiation_id, {"type": "new_message", "message": saved}
                )
    except Exception:
        await ws_manager.disconnect_room(negotiation_id, websocket)


# ==============================================================================
# 7. FRONTEND INTÉGRÉ COMPLET (BALEX VENTE)
# ==============================================================================
FRONTEND_HTML = f"""<!DOCTYPE html>
<html lang="fr" class="dark">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0" />
  <title>Balex Vente — Courtage Automobile de Luxe (Algérie)</title>
  <script src="https://cdn.tailwindcss.com"></script>
  <script>
    tailwind.config = {{
      darkMode: 'class',
      theme: {{
        extend: {{
          colors: {{
            obsidian: '#07090E',
            anthracite: '#111622',
            surface: '#161D2E',
            electric: '#007BFF',
            cyanlux: '#00D2FF'
          }}
        }}
      }}
    }};
  </script>
  <script
    async
    crossorigin="anonymous"
    data-clerk-publishable-key="{CLERK_PUBLISHABLE_KEY}"
    src="{CLERK_FRONTEND_API.rstrip('/')}/npm/@clerk/clerk-js@latest/dist/clerk.browser.js"
    type="text/javascript"
  ></script>
  <style>
    body {{ background-color: #07090E; color: #F8FAFC; font-family: Inter, system-ui, -apple-system, sans-serif; }}
    .glass {{ background: rgba(17, 22, 34, 0.90); backdrop-filter: blur(14px); border: 1px solid rgba(0, 210, 255, 0.16); }}
    .electric-glow {{ box-shadow: 0 0 28px rgba(0, 123, 255, 0.28); }}
  </style>
</head>
<body class="min-h-screen bg-obsidian text-slate-100">
  <!-- NAVBAR -->
  <header class="sticky top-0 z-40 glass border-b border-slate-800/80">
    <div class="max-w-7xl mx-auto px-4 sm:px-6 h-16 flex items-center justify-between gap-3">
      <div class="flex items-center gap-2.5">
        <button id="btn-nav-back" onclick="goBackSmart()" class="hidden px-2.5 py-1.5 rounded-xl bg-surface hover:bg-slate-800 border border-slate-700 text-xs font-semibold text-cyanlux items-center gap-1 transition" title="Retour">
          ← Retour
        </button>
        <div onclick="navigateTo('showroom')" class="flex items-center gap-2.5 cursor-pointer">
          <div class="w-9 h-9 rounded-xl bg-gradient-to-br from-electric to-cyanlux p-[1.5px] electric-glow">
            <div class="w-full h-full bg-obsidian rounded-[10px] flex items-center justify-center">
              <svg width="20" height="20" viewBox="0 0 24 24" fill="none">
                <path d="M4 17L11 5L15 12L20 7" stroke="#00D2FF" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"/>
                <circle cx="19" cy="17" r="3" stroke="#007BFF" stroke-width="2.2"/>
              </svg>
            </div>
          </div>
          <div>
            <div class="flex items-center gap-2">
              <span class="font-bold tracking-tight text-base sm:text-lg text-white">BALEX VENTE</span>
              <span class="text-[10px] px-2 py-0.5 rounded-full bg-electric/15 text-cyanlux border border-cyanlux/30 font-medium">ALGÉRIE • OPAQUE</span>
            </div>
          </div>
        </div>
      </div>

      <div class="flex items-center gap-2 sm:gap-3">
        <span id="ws-badge" class="hidden md:inline-flex items-center gap-1.5 text-xs px-2.5 py-1 rounded-full bg-slate-900 border border-slate-800 text-slate-400">
          <span class="w-2 h-2 rounded-full bg-amber-400" id="ws-dot"></span>
          <span id="ws-label">Connexion...</span>
        </span>
        <div id="user-pill" class="hidden items-center gap-2 px-2.5 py-1.5 rounded-xl bg-surface border border-slate-700/70 text-xs">
          <span id="user-name" class="font-semibold text-white max-w-[110px] truncate"></span>
          <span id="user-role-badge" class="px-2 py-0.5 rounded-md font-bold uppercase text-[10px]"></span>
        </div>
        <div id="clerk-auth-area"></div>
      </div>
    </div>
  </header>

  <!-- ÉCRAN DE CONNEXION / INSCRIPTION CLERK -->
  <main id="auth-screen" class="max-w-5xl mx-auto px-4 py-10">
    <div class="grid lg:grid-cols-2 gap-8 items-center">
      <div class="space-y-4">
        <div class="inline-flex items-center gap-2 px-3 py-1 rounded-full bg-electric/10 border border-electric/30 text-cyanlux text-xs font-medium">
          Algorithme de Courtage Opaque & Salon Tripartite
        </div>
        <h1 class="text-3xl sm:text-5xl font-extrabold tracking-tight leading-tight text-white">
          Vendez et achetez des véhicules de prestige en <span class="text-transparent bg-clip-text bg-gradient-to-r from-electric to-cyanlux">toute confidentialité</span>.
        </h1>
        <p class="text-slate-400 text-sm sm:text-base leading-relaxed">
          Connectez-vous avec <strong>Google</strong> ou votre <strong>adresse email</strong> pour accéder au Showroom privé, déposer un véhicule (jusqu'à 10 photos HD) ou ouvrir l'espace Administrateur.
        </p>
      </div>

      <div class="glass rounded-2xl p-4 sm:p-6 flex flex-col items-center justify-center min-h-[420px]">
        <div class="w-full max-w-[400px] grid grid-cols-2 gap-2 p-1 rounded-xl bg-obsidian border border-slate-800 mb-4">
          <button id="auth-mode-signin" onclick="renderClerkAuthWidget('signIn')" class="py-2 rounded-lg text-xs font-bold bg-electric text-white transition">
            Se connecter
          </button>
          <button id="auth-mode-signup" onclick="renderClerkAuthWidget('signUp')" class="py-2 rounded-lg text-xs font-bold text-slate-400 hover:text-white transition">
            Créer un compte
          </button>
        </div>
        <div id="clerk-auth-widget" class="w-full flex justify-center"></div>
      </div>
    </div>
  </main>

  <!-- DASHBOARD PRINCIPAL -->
  <main id="dashboard-screen" class="hidden max-w-7xl mx-auto px-4 sm:px-6 py-5 space-y-5">
    <div class="glass rounded-2xl p-3.5 flex flex-wrap items-center justify-between gap-3">
      <div class="flex flex-wrap items-center gap-2">
        <button onclick="navigateTo('showroom')" id="tab-showroom" class="px-3.5 py-2 rounded-xl text-xs sm:text-sm font-semibold bg-electric text-white transition">
          Showroom Acheteur
        </button>
        <button onclick="navigateTo('seller')" id="tab-seller" class="px-3.5 py-2 rounded-xl text-xs sm:text-sm font-semibold bg-surface text-slate-300 hover:text-white border border-slate-700/60 transition">
          Espace Vendeur (+10 Photos HD)
        </button>
        <button onclick="navigateTo('admin')" id="tab-admin" class="hidden px-3.5 py-2 rounded-xl text-xs sm:text-sm font-semibold bg-amber-500/15 text-amber-300 hover:bg-amber-500/25 border border-amber-500/40 transition">
          Tour de Contrôle Admin
        </button>
        <button onclick="scrollToChat()" class="px-3.5 py-2 rounded-xl text-xs sm:text-sm font-semibold bg-cyanlux/15 text-cyanlux border border-cyanlux/30 hover:bg-cyanlux/25 transition">
          Salons & Chat (<span id="nav-neg-count">0</span>)
        </button>
      </div>

      <div id="role-switcher-box" class="flex items-center gap-2 text-xs">
        <span class="text-slate-400">Mode :</span>
        <button onclick="setPreferredRole('buyer')" id="btn-role-buyer" class="px-2.5 py-1.5 rounded-lg bg-surface border border-slate-700 text-slate-200 hover:border-cyanlux">Acheteur</button>
        <button onclick="setPreferredRole('seller')" id="btn-role-seller" class="px-2.5 py-1.5 rounded-lg bg-surface border border-slate-700 text-slate-200 hover:border-cyanlux">Vendeur</button>
      </div>
    </div>

    <!-- SECTION 1 : SHOWROOM ACHETEUR -->
    <section id="section-showroom" class="space-y-4">
      <div class="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h2 class="text-lg sm:text-xl font-bold text-white">Showroom Privé — Véhicules Disponibles</h2>
          <p class="text-xs text-slate-400">Clique sur « Négocier » pour ouvrir instantanément un salon chiffré avec le courtier Balex.</p>
        </div>
        <div class="flex items-center gap-2">
          <input id="filter-wilaya" oninput="renderVehicles()" type="text" placeholder="Filtrer par wilaya..." class="px-3 py-2 rounded-xl bg-surface border border-slate-700 text-xs sm:text-sm text-white placeholder-slate-500 focus:outline-none focus:border-cyanlux" />
          <button onclick="refreshAll()" class="px-3 py-2 rounded-xl bg-surface hover:bg-slate-800 border border-slate-700 text-xs font-medium">Actualiser</button>
        </div>
      </div>
      <div id="vehicles-grid" class="grid md:grid-cols-2 lg:grid-cols-3 gap-5"></div>
    </section>

    <!-- SECTION 2 : ESPACE VENDEUR -->
    <section id="section-seller" class="hidden grid lg:grid-cols-12 gap-6">
      <div class="lg:col-span-7 glass rounded-2xl p-5 space-y-4">
        <div class="flex items-center justify-between">
          <div>
            <h2 class="text-lg sm:text-xl font-bold text-white">Déposer un Véhicule en Courtage Opaque</h2>
            <p class="text-xs text-slate-400">Prix net confidentiel • Jusqu'à 10 photos haute définition</p>
          </div>
          <span class="text-xs px-2.5 py-1 rounded-lg bg-electric/15 text-cyanlux border border-cyanlux/30">Max 10 photos</span>
        </div>

        <form id="seller-vehicle-form" onsubmit="submitSellerVehicle(event)" class="space-y-3.5">
          <div class="grid sm:grid-cols-3 gap-3">
            <div>
              <label class="block text-xs text-slate-400 mb-1">Marque *</label>
              <input name="brand" required placeholder="Porsche, Mercedes, Audi..." class="w-full px-3 py-2 rounded-xl bg-surface border border-slate-700 text-sm text-white" />
            </div>
            <div>
              <label class="block text-xs text-slate-400 mb-1">Modèle *</label>
              <input name="model" required placeholder="911 Carrera, GLE..." class="w-full px-3 py-2 rounded-xl bg-surface border border-slate-700 text-sm text-white" />
            </div>
            <div>
              <label class="block text-xs text-slate-400 mb-1">Finition</label>
              <input name="trim" placeholder="AMG Line, Sport Chrono..." class="w-full px-3 py-2 rounded-xl bg-surface border border-slate-700 text-sm text-white" />
            </div>
          </div>

          <div class="grid sm:grid-cols-4 gap-3">
            <div>
              <label class="block text-xs text-slate-400 mb-1">Année *</label>
              <input name="year" type="number" min="1980" max="2027" required value="2023" class="w-full px-3 py-2 rounded-xl bg-surface border border-slate-700 text-sm text-white" />
            </div>
            <div>
              <label class="block text-xs text-slate-400 mb-1">Kilométrage (km) *</label>
              <input name="mileage_km" type="number" min="0" required placeholder="18500" class="w-full px-3 py-2 rounded-xl bg-surface border border-slate-700 text-sm text-white" />
            </div>
            <div>
              <label class="block text-xs text-slate-400 mb-1">Wilaya *</label>
              <input name="wilaya" required placeholder="Alger, Oran..." class="w-full px-3 py-2 rounded-xl bg-surface border border-slate-700 text-sm text-white" />
            </div>
            <div>
              <label class="block text-xs text-slate-400 mb-1">Prix Net Vendeur (DZD) *</label>
              <input name="net_price_dzd" type="number" min="500000" step="10000" required placeholder="18500000" class="w-full px-3 py-2 rounded-xl bg-surface border border-slate-700 text-sm text-white" />
            </div>
          </div>

          <div class="grid sm:grid-cols-2 gap-3">
            <div>
              <label class="block text-xs text-slate-400 mb-1">Carburant</label>
              <select name="fuel_type" class="w-full px-3 py-2 rounded-xl bg-surface border border-slate-700 text-sm text-white">
                <option value="Essence">Essence</option>
                <option value="Diesel">Diesel</option>
                <option value="Hybride">Hybride</option>
                <option value="Électrique">Électrique</option>
              </select>
            </div>
            <div>
              <label class="block text-xs text-slate-400 mb-1">Boîte de vitesse</label>
              <select name="transmission" class="w-full px-3 py-2 rounded-xl bg-surface border border-slate-700 text-sm text-white">
                <option value="Automatique">Automatique</option>
                <option value="Manuelle">Manuelle</option>
              </select>
            </div>
          </div>

          <div>
            <label class="block text-xs text-slate-400 mb-1">Description & historique</label>
            <textarea name="description" rows="2" placeholder="État irréprochable, carnet complet..." class="w-full px-3 py-2 rounded-xl bg-surface border border-slate-700 text-sm text-white"></textarea>
          </div>

          <div>
            <label class="block text-xs text-slate-400 mb-1">Photos Haute Définition (jusqu'à 10 fichiers JPG/PNG/WEBP)</label>
            <input id="seller-photos-input" name="photos" type="file" accept="image/jpeg,image/png,image/webp" multiple onchange="validatePhotoCount(this)" class="block w-full text-xs text-slate-300 file:mr-4 file:py-2 file:px-4 file:rounded-xl file:border-0 file:text-xs file:font-semibold file:bg-electric file:text-white hover:file:bg-blue-600 cursor-pointer" />
            <p id="photo-count-hint" class="text-[11px] text-slate-400 mt-1">0 / 10 photos sélectionnées</p>
          </div>

          <button id="btn-submit-vehicle" type="submit" class="w-full py-3 rounded-xl bg-gradient-to-r from-electric to-cyanlux text-obsidian font-bold text-sm hover:opacity-95 transition">
            Soumettre discrètement au courtier Balex
          </button>
        </form>
      </div>

      <div class="lg:col-span-5 glass rounded-2xl p-5 space-y-3">
        <h3 class="text-base sm:text-lg font-bold text-white">Mes Véhicules Soumis</h3>
        <div id="seller-my-vehicles" class="space-y-3"></div>
      </div>
    </section>

    <!-- SECTION 3 : TOUR DE CONTRÔLE ADMIN -->
    <section id="section-admin" class="hidden space-y-4">
      <div class="glass rounded-2xl p-5 space-y-4">
        <div>
          <h2 class="text-lg sm:text-xl font-bold text-amber-300">Tour de Contrôle Administrateur — Marge Opaque</h2>
          <p class="text-xs text-slate-400">Ajuste ta marge commerciale confidentielle et publie les véhicules dans le Showroom.</p>
        </div>
        <div id="admin-vehicles-list" class="space-y-3"></div>
      </div>
    </section>

    <!-- SECTION 4 : SALONS DE NÉGOCIATION & MESSAGERIE TEMPS RÉEL -->
    <section id="chat-section" class="glass rounded-2xl p-4 sm:p-6 space-y-4">
      <div class="p-3.5 rounded-xl bg-obsidian/80 border border-slate-800 space-y-3">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h3 class="font-bold text-white text-sm sm:text-base">1. Choisir ou démarrer un Salon de Négociation</h3>
            <p class="text-[11px] text-slate-400">Sélectionne un salon existant ou démarre une discussion sur un véhicule publié :</p>
          </div>
          <span class="text-[11px] px-2.5 py-1 rounded-full bg-cyanlux/10 text-cyanlux border border-cyanlux/30">Temps réel WebSocket</span>
        </div>

        <div class="grid sm:grid-cols-2 gap-2.5">
          <div>
            <label class="block text-[11px] text-slate-400 mb-1">Salons actifs :</label>
            <select id="salon-quick-select" onchange="if(this.value) selectNegotiation(this.value)" class="w-full px-3 py-2.5 rounded-xl bg-surface border border-cyanlux/40 text-xs sm:text-sm text-white">
              <option value="">-- Aucun salon actif --</option>
            </select>
          </div>

          <div>
            <label class="block text-[11px] text-slate-400 mb-1">Démarrer sur un véhicule :</label>
            <div class="flex gap-2">
              <select id="vehicle-quick-start-select" class="flex-1 px-3 py-2.5 rounded-xl bg-surface border border-slate-700 text-xs sm:text-sm text-white">
                <option value="">-- Choisir un véhicule --</option>
              </select>
              <button type="button" onclick="quickStartSelectedVehicle()" class="px-3.5 py-2.5 rounded-xl bg-electric hover:bg-blue-600 text-white font-bold text-xs whitespace-nowrap">
                Ouvrir Salon
              </button>
            </div>
          </div>
        </div>
      </div>

      <div class="grid lg:grid-cols-12 gap-5">
        <div class="lg:col-span-4 space-y-2 border-b lg:border-b-0 lg:border-r border-slate-800 pb-3 lg:pb-0 lg:pr-4">
          <div class="text-xs font-semibold text-slate-300 uppercase tracking-wider">Mes Salons</div>
          <div id="negotiations-list" class="space-y-2 max-h-[260px] lg:max-h-[380px] overflow-y-auto pr-1"></div>
        </div>

        <div class="lg:col-span-8 flex flex-col justify-between min-h-[360px]">
          <div id="chat-header" class="pb-3 border-b border-slate-800 flex flex-wrap items-center justify-between gap-3">
            <div>
              <div id="chat-title" class="font-bold text-white text-sm sm:text-base">Aucun salon sélectionné</div>
              <div id="chat-subtitle" class="text-xs text-slate-400">Choisis un salon ci-dessus ou clique sur « Négocier » sur une voiture.</div>
            </div>
            <div id="admin-unlock-controls" class="hidden items-center gap-2">
              <input id="agreed-price-input" type="number" min="100000" step="10000" placeholder="Prix convenu (DZD)" class="w-36 px-3 py-1.5 rounded-xl bg-surface border border-amber-500/40 text-xs text-white" />
              <button onclick="unlockTripartiteMeeting()" class="px-3.5 py-2 rounded-xl bg-gradient-to-r from-amber-400 to-orange-500 text-obsidian font-extrabold text-xs hover:opacity-95 transition">
                Se Rencontrer
              </button>
            </div>
          </div>

          <div id="chat-messages" class="flex-1 py-4 space-y-3 max-h-[320px] overflow-y-auto px-1">
            <div class="text-xs text-slate-500 text-center py-8">Sélectionne ou ouvre un salon ci-dessus pour envoyer des messages en temps réel.</div>
          </div>

          <form id="chat-form" onsubmit="sendChatMessage(event)" class="pt-3 border-t border-slate-800 flex gap-2">
            <input id="chat-input" type="text" placeholder="Écrire un message sécurisé en temps réel..." class="flex-1 px-3.5 py-2.5 rounded-xl bg-surface border border-slate-700 text-sm text-white focus:outline-none focus:border-cyanlux" />
            <button id="chat-send-btn" type="submit" class="px-4 sm:px-5 py-2.5 rounded-xl bg-electric hover:bg-blue-600 text-white font-semibold text-sm transition">
              Envoyer
            </button>
          </form>
        </div>
      </div>
    </section>
  </main>

  <div id="toast" class="fixed bottom-5 right-5 z-50 hidden max-w-sm px-4 py-3 rounded-xl glass border border-cyanlux/40 text-xs text-white shadow-2xl"></div>

  <script>
    let currentUser = null;
    let currentToken = null;
    let vehiclesCache = [];
    let negotiationsCache = [];
    let activeNegotiationId = null;
    let activeTab = 'showroom';
    let navHistoryStack = ['showroom'];
    let roomWs = null;
    let globalWs = null;
    let currentAuthMode = 'signIn';

    function showToast(msg) {{
      const el = document.getElementById('toast');
      el.textContent = msg;
      el.classList.remove('hidden');
      clearTimeout(window._toastTimer);
      window._toastTimer = setTimeout(() => el.classList.add('hidden'), 4500);
    }}

    function formatDZD(val) {{
      return Number(val || 0).toLocaleString('fr-FR') + ' DZD';
    }}

    function updateBackButtonVisibility() {{
      const btn = document.getElementById('btn-nav-back');
      if (!btn) return;
      if (navHistoryStack.length > 1 || activeTab !== 'showroom') {{
        btn.classList.remove('hidden');
        btn.classList.add('inline-flex');
      }} else {{
        btn.classList.add('hidden');
        btn.classList.remove('inline-flex');
      }}
    }}

    function navigateTo(tab, pushHistory = true) {{
      if (!['showroom', 'seller', 'admin'].includes(tab)) tab = 'showroom';
      activeTab = tab;

      ['showroom', 'seller', 'admin'].forEach(t => {{
        const sec = document.getElementById(`section-${{t}}`);
        if (sec) sec.classList.toggle('hidden', t !== tab);
        const btn = document.getElementById(`tab-${{t}}`);
        if (!btn || t === 'admin') return;
        btn.className = t === tab
          ? 'px-3.5 py-2 rounded-xl text-xs sm:text-sm font-semibold bg-electric text-white transition'
          : 'px-3.5 py-2 rounded-xl text-xs sm:text-sm font-semibold bg-surface text-slate-300 hover:text-white border border-slate-700/60 transition';
      }});

      if (pushHistory) {{
        if (navHistoryStack[navHistoryStack.length - 1] !== tab) {{
          navHistoryStack.push(tab);
        }}
        window.history.pushState({{ tab, negotiationId: activeNegotiationId }}, '', `#${{tab}}`);
      }}
      updateBackButtonVisibility();
    }}

    function goBackSmart() {{
      if (navHistoryStack.length > 1) {{
        navHistoryStack.pop();
        const prev = navHistoryStack[navHistoryStack.length - 1] || 'showroom';
        navigateTo(prev, false);
        window.history.replaceState({{ tab: prev, negotiationId: activeNegotiationId }}, '', `#${{prev}}`);
      }} else if (activeTab !== 'showroom') {{
        navHistoryStack = ['showroom'];
        navigateTo('showroom', false);
        window.history.replaceState({{ tab: 'showroom', negotiationId: activeNegotiationId }}, '', '#showroom');
      }}
    }}

    window.addEventListener('popstate', (event) => {{
      const st = event.state;
      if (st && st.tab) {{
        navigateTo(st.tab, false);
        if (st.negotiationId && st.negotiationId !== activeNegotiationId) {{
          selectNegotiation(st.negotiationId, false);
        }}
      }} else {{
        const hashTab = (window.location.hash || '').replace('#', '');
        navigateTo(['showroom', 'seller', 'admin'].includes(hashTab) ? hashTab : 'showroom', false);
      }}
    }});

    function scrollToChat() {{
      document.getElementById('chat-section')?.scrollIntoView({{ behavior: 'smooth' }});
    }}

    function validatePhotoCount(input) {{
      const count = input.files ? input.files.length : 0;
      const hint = document.getElementById('photo-count-hint');
      if (count > 10) {{
        hint.textContent = `${{count}} photos sélectionnées — Maximum 10 autorisées !`;
        hint.className = 'text-[11px] text-rose-400 font-semibold mt-1';
      }} else {{
        hint.textContent = `${{count}} / 10 photos sélectionnées`;
        hint.className = 'text-[11px] text-cyanlux mt-1';
      }}
    }}

    async function getAuthHeaders(isMultipart = false) {{
      const token = await window.Clerk?.session?.getToken();
      if (!token) throw new Error('Session Clerk non active');
      currentToken = token;
      const h = {{ 'Authorization': `Bearer ${{token}}` }};
      if (!isMultipart) h['Content-Type'] = 'application/json';
      return h;
    }}

    async function apiFetch(path, options = {{}}) {{
      const isMultipart = options.body instanceof FormData;
      const headers = await getAuthHeaders(isMultipart);
      const res = await fetch(path, {{
        ...options,
        headers: {{ ...headers, ...(options.headers || {{}}) }}
      }});
      const data = await res.json().catch(() => ({{}}));
      if (!res.ok) {{
        throw new Error(data.detail || `Erreur API (${{res.status}})`);
      }}
      return data;
    }}

    async function setPreferredRole(role) {{
      try {{
        const data = await apiFetch('/api/me', {{
          method: 'PATCH',
          body: JSON.stringify({{ preferred_role: role }})
        }});
        currentUser = data.user;
        renderUserBadge();
        showToast(`Profil basculé en mode ${{role === 'seller' ? 'Vendeur' : 'Acheteur'}}`);
        await refreshAll();
      }} catch (err) {{
        showToast(err.message);
      }}
    }}

    function renderUserBadge() {{
      if (!currentUser) return;
      document.getElementById('user-pill').classList.remove('hidden');
      document.getElementById('user-pill').classList.add('flex');
      document.getElementById('user-name').textContent = currentUser.full_name || currentUser.email;
      const badge = document.getElementById('user-role-badge');
      const role = currentUser.role;
      badge.textContent = role;
      badge.className = role === 'admin'
        ? 'px-2 py-0.5 rounded-md font-bold uppercase text-[10px] bg-amber-500/20 text-amber-300 border border-amber-400/40'
        : role === 'seller'
        ? 'px-2 py-0.5 rounded-md font-bold uppercase text-[10px] bg-cyanlux/20 text-cyanlux border border-cyanlux/40'
        : 'px-2 py-0.5 rounded-md font-bold uppercase text-[10px] bg-electric/20 text-blue-300 border border-electric/40';

      document.getElementById('tab-admin').classList.toggle('hidden', role !== 'admin');
      document.getElementById('role-switcher-box').classList.toggle('hidden', role === 'admin');
    }}

    function renderVehicles() {{
      const filterWilaya = (document.getElementById('filter-wilaya')?.value || '').trim().toLowerCase();
      const grid = document.getElementById('vehicles-grid');
      const publicVehicles = vehiclesCache.filter(v =>
        ['published', 'negotiating', 'meeting_unlocked'].includes(v.status) &&
        (!filterWilaya || (v.wilaya || '').toLowerCase().includes(filterWilaya))
      );

      const quickVehicleSelect = document.getElementById('vehicle-quick-start-select');
      if (quickVehicleSelect) {{
        const allAvailable = vehiclesCache.filter(v => ['published', 'negotiating', 'meeting_unlocked'].includes(v.status));
        quickVehicleSelect.innerHTML = allAvailable.length
          ? `<option value="">-- Choisir un véhicule (${{allAvailable.length}} dispo) --</option>` +
            allAvailable.map(v => `<option value="${{v.id}}">${{v.brand}} ${{v.model}} (${{v.year}}) - ${{v.wilaya}}</option>`).join('')
          : `<option value="">-- Aucun véhicule publié pour le moment --</option>`;
      }}

      if (!publicVehicles.length) {{
        grid.innerHTML = `<div class="col-span-full glass rounded-2xl p-8 text-center text-sm text-slate-400">Aucun véhicule publié pour le moment. ${{(currentUser?.role === 'admin') ? 'Ouvre « Tour de Contrôle Admin » pour valider la marge et publier un véhicule.' : 'Dépose un véhicule dans « Espace Vendeur » ou attends la publication du courtier.'}}</div>`;
      }} else {{
        grid.innerHTML = publicVehicles.map(v => {{
          const mainPhoto = (v.photos && v.photos[0]?.public_url) || '';
          const photoCount = (v.photos || []).length;
          return `
            <div class="glass rounded-2xl overflow-hidden flex flex-col justify-between">
              <div>
                <div class="h-48 bg-surface relative flex items-center justify-center overflow-hidden">
                  ${{mainPhoto
                    ? `<img src="${{mainPhoto}}" alt="${{v.brand}} ${{v.model}}" class="w-full h-full object-cover" />`
                    : `<span class="text-xs text-slate-500">Aucune photo HD</span>`
                  }}
                  <span class="absolute top-3 left-3 px-2.5 py-1 rounded-lg bg-obsidian/80 text-cyanlux text-xs font-semibold border border-cyanlux/30">${{v.wilaya}}</span>
                  <span class="absolute top-3 right-3 px-2 py-1 rounded-lg bg-obsidian/80 text-slate-200 text-[11px]">${{photoCount}}/10 photos</span>
                </div>
                <div class="p-4 space-y-2">
                  <div class="flex items-start justify-between gap-2">
                    <h3 class="font-bold text-white text-base">${{v.brand}} ${{v.model}} <span class="text-slate-400 font-normal text-xs">${{v.trim || ''}}</span></h3>
                    <span class="text-xs px-2 py-0.5 rounded bg-slate-800 text-slate-300">${{v.year}}</span>
                  </div>
                  <p class="text-xs text-slate-400">${{Number(v.mileage_km).toLocaleString('fr-FR')}} km • ${{v.fuel_type}} • ${{v.transmission}}</p>
                  <p class="text-xs text-slate-300 line-clamp-2">${{v.description || 'Véhicule vérifié par Balex Vente.'}}</p>
                </div>
              </div>
              <div class="p-4 pt-2 border-t border-slate-800/80 flex items-center justify-between gap-2">
                <div>
                  <div class="text-[11px] text-slate-400">Prix Public</div>
                  <div class="font-extrabold text-cyanlux text-sm">${{formatDZD(v.public_price_dzd)}}</div>
                </div>
                <button onclick="startNegotiation('${{v.id}}')" class="px-3.5 py-2 rounded-xl bg-electric hover:bg-blue-600 text-white text-xs font-bold transition">
                  Négocier
                </button>
              </div>
            </div>
          `;
        }}).join('');
      }}

      const myList = document.getElementById('seller-my-vehicles');
      const mine = vehiclesCache.filter(v => v.seller_clerk_id === currentUser?.clerk_user_id);
      myList.innerHTML = mine.length ? mine.map(v => `
        <div class="p-3.5 rounded-xl bg-surface border border-slate-800 space-y-1.5">
          <div class="flex items-center justify-between">
            <span class="font-bold text-sm text-white">${{v.brand}} ${{v.model}} (${{v.year}})</span>
            <span class="text-[11px] px-2 py-0.5 rounded bg-slate-900 text-cyanlux border border-cyanlux/30">${{v.status}}</span>
          </div>
          <div class="text-xs text-slate-400">Wilaya : ${{v.wilaya}} • ${{Number(v.mileage_km).toLocaleString('fr-FR')}} km • ${{(v.photos || []).length}} photo(s)</div>
          <div class="text-xs text-emerald-300 font-semibold">Prix net garanti : ${{formatDZD(v.net_price_dzd)}}</div>
        </div>
      `).join('') : `<div class="text-xs text-slate-500">Aucun véhicule déposé pour le moment.</div>`;

      if (currentUser?.role === 'admin') {{
        const adminBox = document.getElementById('admin-vehicles-list');
        adminBox.innerHTML = vehiclesCache.length ? vehiclesCache.map(v => `
          <div class="p-4 rounded-xl bg-surface border border-slate-800 flex flex-wrap items-center justify-between gap-4">
            <div class="space-y-1">
              <div class="font-bold text-white text-sm">${{v.brand}} ${{v.model}} (${{v.year}}) — <span class="text-cyanlux">${{v.wilaya}}</span></div>
              <div class="text-xs text-slate-400">
                Net Vendeur : <strong class="text-emerald-300">${{formatDZD(v.net_price_dzd)}}</strong> |
                Prix Public : <strong class="text-white">${{formatDZD(v.public_price_dzd)}}</strong> |
                Statut : <strong class="text-amber-300">${{v.status}}</strong> |
                Photos : <strong>${{(v.photos || []).length}}/10</strong>
              </div>
            </div>
            <div class="flex flex-wrap items-center gap-2">
              <input id="margin-${{v.id}}" type="number" min="0" step="50000" value="${{v.margin_dzd ?? 500000}}" class="w-36 px-2.5 py-1.5 rounded-lg bg-obsidian border border-slate-700 text-xs text-white" placeholder="Marge DZD" />
              <select id="status-${{v.id}}" class="px-2.5 py-1.5 rounded-lg bg-obsidian border border-slate-700 text-xs text-white">
                <option value="published" ${{v.status === 'published' ? 'selected' : ''}}>Publier</option>
                <option value="pending_review" ${{v.status === 'pending_review' ? 'selected' : ''}}>En attente</option>
                <option value="negotiating" ${{v.status === 'negotiating' ? 'selected' : ''}}>En négociation</option>
                <option value="sold" ${{v.status === 'sold' ? 'selected' : ''}}>Vendu</option>
              </select>
              <button onclick="adminSaveVehicle('${{v.id}}')" class="px-3.5 py-1.5 rounded-lg bg-amber-400 text-obsidian font-bold text-xs hover:bg-amber-300">
                Valider Marge
              </button>
            </div>
          </div>
        `).join('') : `<div class="text-xs text-slate-400">Aucun véhicule soumis pour le moment.</div>`;
      }}
    }}

    async function adminSaveVehicle(vehicleId) {{
      const margin = Number(document.getElementById(`margin-${{vehicleId}}`).value || 0);
      const statusVal = document.getElementById(`status-${{vehicleId}}`).value;
      try {{
        await apiFetch(`/api/admin/vehicles/${{vehicleId}}/review`, {{
          method: 'PATCH',
          body: JSON.stringify({{ margin_dzd: margin, status: statusVal }})
        }});
        showToast('Marge opaque enregistrée et véhicule mis à jour.');
        await refreshAll();
      }} catch (err) {{
        showToast(err.message);
      }}
    }}

    async function submitSellerVehicle(e) {{
      e.preventDefault();
      const input = document.getElementById('seller-photos-input');
      if (input.files && input.files.length > 10) {{
        showToast('Maximum 10 photos autorisées.');
        return;
      }}
      const btn = document.getElementById('btn-submit-vehicle');
      btn.disabled = true;
      btn.textContent = 'Envoi sécurisé en cours...';
      try {{
        const fd = new FormData(e.target);
        await apiFetch('/api/vehicles', {{ method: 'POST', body: fd }});
        e.target.reset();
        validatePhotoCount(input);
        showToast('Véhicule soumis discrètement au courtier Balex.');
        await refreshAll();
      }} catch (err) {{
        showToast(err.message);
      }} finally {{
        btn.disabled = false;
        btn.textContent = 'Soumettre discrètement au courtier Balex';
      }}
    }}

    function renderNegotiationsList() {{
      const box = document.getElementById('negotiations-list');
      const selectEl = document.getElementById('salon-quick-select');
      const countEl = document.getElementById('nav-neg-count');
      if (countEl) countEl.textContent = String(negotiationsCache.length);

      if (selectEl) {{
        if (!negotiationsCache.length) {{
          selectEl.innerHTML = `<option value="">-- Aucun salon actif --</option>`;
        }} else {{
          selectEl.innerHTML = negotiationsCache.map(n =>
            `<option value="${{n.id}}" ${{n.id === activeNegotiationId ? 'selected' : ''}}>${{n.vehicle_label || 'Véhicule'}} (${{n.meeting_unlocked ? 'Tripartite' : 'Filtré'}})</option>`
          ).join('');
        }}
      }}

      if (!negotiationsCache.length) {{
        box.innerHTML = `<div class="text-xs text-slate-500 p-3 rounded-xl bg-obsidian/50 border border-slate-800">Aucun salon actif. Sélectionne un véhicule ci-dessus et clique sur « Ouvrir Salon ».</div>`;
        return;
      }}
      box.innerHTML = negotiationsCache.map(n => {{
        const isActive = n.id === activeNegotiationId;
        const badge = n.meeting_unlocked
          ? `<span class="text-[10px] px-2 py-0.5 rounded bg-emerald-500/20 text-emerald-300 border border-emerald-500/40 font-bold">TRIPARTITE</span>`
          : `<span class="text-[10px] px-2 py-0.5 rounded bg-electric/20 text-cyanlux border border-electric/40">FILTRÉ</span>`;
        return `
          <button onclick="selectNegotiation('${{n.id}}')" class="w-full text-left p-3 rounded-xl border transition ${{isActive ? 'bg-surface border-cyanlux' : 'bg-obsidian/60 border-slate-800 hover:border-slate-700'}}">
            <div class="flex items-center justify-between gap-2">
              <span class="font-semibold text-xs text-white truncate">${{n.vehicle_label || 'Véhicule'}}</span>
              ${{badge}}
            </div>
            <div class="text-[11px] text-slate-400 mt-1">${{n.wilaya || ''}} • ${{formatDZD(n.public_price_dzd)}}</div>
          </button>
        `;
      }}).join('');
    }}

    async function quickStartSelectedVehicle() {{
      const sel = document.getElementById('vehicle-quick-start-select');
      const vid = sel?.value;
      if (!vid) {{
        showToast('Choisis d’abord un véhicule publié dans la liste.');
        return;
      }}
      await startNegotiation(vid);
    }}

    async function startNegotiation(vehicleId) {{
      try {{
        const data = await apiFetch('/api/negotiations/start', {{
          method: 'POST',
          body: JSON.stringify({{
            vehicle_id: vehicleId,
            initial_message: 'Bonjour, je souhaite discuter de ce véhicule avec le courtier Balex.'
          }})
        }});
        await refreshNegotiations();
        await selectNegotiation(data.negotiation.id);
        scrollToChat();
      }} catch (err) {{
        showToast(err.message);
      }}
    }}

    async function selectNegotiation(negId, pushHistory = true) {{
      activeNegotiationId = negId;
      renderNegotiationsList();
      if (pushHistory) {{
        window.history.pushState({{ tab: activeTab, negotiationId: negId }}, '', `#${{activeTab}}`);
      }}
      try {{
        const data = await apiFetch(`/api/negotiations/${{negId}}/messages`);
        const neg = data.negotiation;
        const matchedInfo = negotiationsCache.find(x => x.id === negId);
        document.getElementById('chat-title').textContent = `${{matchedInfo?.vehicle_label || 'Salon'}} — ${{neg.meeting_unlocked ? 'Tripartite « Se Rencontrer »' : 'Filtré Courtier ↔ Acheteur'}}`;
        document.getElementById('chat-subtitle').textContent = neg.meeting_unlocked
          ? `Réunion active : Vendeur + Acheteur + Courtier (Superviseur) • Prix convenu : ${{formatDZD(neg.agreed_price_dzd)}}`
          : 'Messagerie protégée : échanges filtrés en temps réel avec le courtier Balex.';

        const unlockBox = document.getElementById('admin-unlock-controls');
        if (currentUser?.role === 'admin') {{
          unlockBox.classList.remove('hidden');
          unlockBox.classList.add('flex');
        }} else {{
          unlockBox.classList.add('hidden');
        }}

        const msgsEl = document.getElementById('chat-messages');
        msgsEl.innerHTML = (data.messages || []).map(renderMessageBubble).join('');
        msgsEl.scrollTop = msgsEl.scrollHeight;
        connectRoomWebSocket(negId);
      }} catch (err) {{
        showToast(err.message);
      }}
    }}

    function renderMessageBubble(m) {{
      if (m.sender_role === 'system') {{
        return `
          <div class="p-3.5 rounded-xl bg-emerald-500/10 border border-emerald-400/40 text-emerald-200 text-xs font-medium">
            <div class="font-bold uppercase text-[10px] tracking-wider text-emerald-300 mb-1">${{m.sender_alias}}</div>
            ${{m.content}}
          </div>
        `;
      }}
      const mine = m.sender_clerk_id === currentUser?.clerk_user_id;
      return `
        <div class="flex flex-col ${{mine ? 'items-end' : 'items-start'}}">
          <span class="text-[10px] text-slate-400 mb-1 px-1">${{m.sender_alias}}</span>
          <div class="max-w-[80%] px-3.5 py-2.5 rounded-2xl text-xs ${{mine ? 'bg-electric text-white' : 'bg-surface text-slate-100 border border-slate-700/70'}}">
            ${{m.content}}
          </div>
        </div>
      `;
    }}

    async function sendChatMessage(e) {{
      e.preventDefault();
      const input = document.getElementById('chat-input');
      const text = input.value.trim();
      if (!text) return;

      if (!activeNegotiationId && negotiationsCache.length > 0) {{
        await selectNegotiation(negotiationsCache[0].id);
      }}

      if (!activeNegotiationId) {{
        showToast('Choisis d’abord un véhicule dans « Démarrer sur un véhicule » ci-dessus.');
        return;
      }}

      input.value = '';
      if (roomWs && roomWs.readyState === WebSocket.OPEN) {{
        roomWs.send(JSON.stringify({{ type: 'chat_message', content: text }}));
      }} else {{
        try {{
          await apiFetch(`/api/negotiations/${{activeNegotiationId}}/messages`, {{
            method: 'POST',
            body: JSON.stringify({{ content: text }})
          }});
        }} catch (err) {{
          showToast(err.message);
        }}
      }}
    }}

    async function unlockTripartiteMeeting() {{
      if (!activeNegotiationId) return;
      const priceVal = Number(document.getElementById('agreed-price-input').value || 0);
      try {{
        await apiFetch(`/api/negotiations/${{activeNegotiationId}}/unlock-meeting`, {{
          method: 'POST',
          body: JSON.stringify({{ agreed_price_dzd: priceVal > 0 ? priceVal : null }})
        }});
        showToast('Bascule « Se Rencontrer » activée ! Salon tripartite ouvert.');
        await refreshNegotiations();
        await selectNegotiation(activeNegotiationId);
      }} catch (err) {{
        showToast(err.message);
      }}
    }}

    function connectRoomWebSocket(negId) {{
      if (roomWs) {{
        roomWs.close();
        roomWs = null;
      }}
      if (!currentToken) return;
      const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
      roomWs = new WebSocket(`${{proto}}//${{location.host}}/ws/negotiations/${{negId}}?token=${{encodeURIComponent(currentToken)}}`);
      roomWs.onmessage = (ev) => {{
        try {{
          const payload = JSON.parse(ev.data);
          if (payload.type === 'new_message' && payload.message) {{
            const msgsEl = document.getElementById('chat-messages');
            msgsEl.insertAdjacentHTML('beforeend', renderMessageBubble(payload.message));
            msgsEl.scrollTop = msgsEl.scrollHeight;
          }} else if (payload.type === 'meeting_unlocked') {{
            if (payload.message) {{
              const msgsEl = document.getElementById('chat-messages');
              msgsEl.insertAdjacentHTML('beforeend', renderMessageBubble(payload.message));
              msgsEl.scrollTop = msgsEl.scrollHeight;
            }}
            showToast('Salon Tripartite « Se Rencontrer » débloqué en temps réel !');
            refreshNegotiations();
          }}
        }} catch (_) {{}}
      }};
    }}

    function connectGlobalWebSocket() {{
      if (globalWs) {{
        globalWs.close();
        globalWs = null;
      }}
      if (!currentToken) return;
      const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
      globalWs = new WebSocket(`${{proto}}//${{location.host}}/ws/global?token=${{encodeURIComponent(currentToken)}}`);
      globalWs.onopen = () => {{
        document.getElementById('ws-dot').className = 'w-2 h-2 rounded-full bg-emerald-400';
        document.getElementById('ws-label').textContent = 'Temps réel actif';
      }};
      globalWs.onclose = () => {{
        document.getElementById('ws-dot').className = 'w-2 h-2 rounded-full bg-amber-400';
        document.getElementById('ws-label').textContent = 'Reconnexion...';
      }};
      globalWs.onmessage = async (ev) => {{
        try {{
          const data = JSON.parse(ev.data);
          if (['vehicle_submitted', 'vehicle_updated'].includes(data.type)) {{
            await refreshVehicles();
          }}
        }} catch (_) {{}}
      }};
    }}

    async function refreshVehicles() {{
      const vData = await apiFetch('/api/vehicles');
      vehiclesCache = vData.vehicles || [];
      renderVehicles();
    }}

    async function refreshNegotiations() {{
      const nData = await apiFetch('/api/negotiations');
      negotiationsCache = nData.negotiations || [];
      renderNegotiationsList();
      if (!activeNegotiationId && negotiationsCache.length > 0) {{
        await selectNegotiation(negotiationsCache[0].id, false);
      }}
    }}

    async function refreshAll() {{
      await Promise.all([refreshVehicles(), refreshNegotiations()]);
    }}

    function renderClerkAuthWidget(mode = 'signIn') {{
      currentAuthMode = mode;
      const container = document.getElementById('clerk-auth-widget');
      const btnIn = document.getElementById('auth-mode-signin');
      const btnUp = document.getElementById('auth-mode-signup');
      if (!container || !window.Clerk) return;

      if (mode === 'signIn') {{
        btnIn.className = 'py-2 rounded-lg text-xs font-bold bg-electric text-white transition';
        btnUp.className = 'py-2 rounded-lg text-xs font-bold text-slate-400 hover:text-white transition';
        window.Clerk.unmountSignUp?.(container);
        window.Clerk.mountSignIn(container, {{
          routing: 'virtual',
          fallbackRedirectUrl: window.location.origin + '/',
          signUpFallbackRedirectUrl: window.location.origin + '/',
        }});
      }} else {{
        btnUp.className = 'py-2 rounded-lg text-xs font-bold bg-electric text-white transition';
        btnIn.className = 'py-2 rounded-lg text-xs font-bold text-slate-400 hover:text-white transition';
        window.Clerk.unmountSignIn?.(container);
        window.Clerk.mountSignUp(container, {{
          routing: 'virtual',
          fallbackRedirectUrl: window.location.origin + '/',
          signInFallbackRedirectUrl: window.location.origin + '/',
        }});
      }}
    }}

    window.addEventListener('load', async () => {{
      const waitClerk = () => new Promise((resolve) => {{
        const iv = setInterval(() => {{
          if (window.Clerk) {{
            clearInterval(iv);
            resolve();
          }}
        }}, 60);
      }});
      await waitClerk();
      await window.Clerk.load();

      const handleAuthState = async () => {{
        if (window.Clerk.user && window.Clerk.session) {{
          document.getElementById('auth-screen').classList.add('hidden');
          document.getElementById('dashboard-screen').classList.remove('hidden');
          window.Clerk.mountUserButton(document.getElementById('clerk-auth-area'), {{
            afterSignOutUrl: window.location.origin + '/'
          }});

          try {{
            const me = await apiFetch('/api/me');
            currentUser = me.user;
            renderUserBadge();
            const initialHash = (window.location.hash || '').replace('#', '');
            const startTab = ['showroom', 'seller', 'admin'].includes(initialHash) ? initialHash : 'showroom';
            window.history.replaceState({{ tab: startTab, negotiationId: null }}, '', `#${{startTab}}`);
            navigateTo(startTab, false);
            connectGlobalWebSocket();
            await refreshAll();
          }} catch (err) {{
            showToast(err.message);
          }}
        }} else {{
          document.getElementById('auth-screen').classList.remove('hidden');
          document.getElementById('dashboard-screen').classList.add('hidden');
          document.getElementById('user-pill').classList.add('hidden');
          document.getElementById('btn-nav-back').classList.add('hidden');
          renderClerkAuthWidget(currentAuthMode);
        }}
      }};

      window.Clerk.addListener(handleAuthState);
      await handleAuthState();
    }});
  </script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
async def serve_frontend() -> HTMLResponse:
    return HTMLResponse(content=FRONTEND_HTML)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("main:app", host="0.0.0.0", port=int(os.getenv("PORT", "8000")), reload=True)
