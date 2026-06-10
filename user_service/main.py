from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from bson import ObjectId
from database import user_collection

app = FastAPI(title="User Service")


class UserCreate(BaseModel):
    name: str
    email: str


def serialize_user(user: dict):
    if user is None:
        return None

    user = dict(user)
    user["id"] = str(user.pop("_id")) if "_id" in user else user.get("id")
    return user


@app.get("/")
def root():
    return {"message": "User Service Running"}


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/users")
def get_users():
    users = [serialize_user(user) for user in user_collection.find({}, sort=[("_id", -1)])]
    return users


@app.get("/api/users/{user_id}")
def get_user(user_id: str):
    user = user_collection.find_one({"id": user_id})
    if user is None:
        raise HTTPException(status_code=404, detail="User tidak ditemukan")
    return serialize_user(user)


@app.post("/api/users")
def create_user(payload: UserCreate):
    user_doc = {"name": payload.name, "email": payload.email}
    result = user_collection.insert_one(user_doc)
    return {
        "name": payload.name,
        "email": payload.email,
        "id": str(result.inserted_id)
    }


@app.delete("/api/users/{user_id}")
def delete_user(user_id: str):
    try:
        oid = ObjectId(user_id)
    except Exception:
        raise HTTPException(status_code=404, detail="User tidak ditemukan")

    result = user_collection.delete_one({"_id": oid})
    if result.deleted_count == 0:
        raise HTTPException(status_code=404, detail="User tidak ditemukan")
    return {"id": user_id, "deleted": True}