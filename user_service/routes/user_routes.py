from fastapi import APIRouter, HTTPException, Depends
from sqlalchemy.orm import Session
from database import SessionLocal
from models import User
from schemas import User as UserSchema
import requests

router = APIRouter()

# 🔗 komunikasi ke book service
def get_books():
    response = requests.get("http://book:8000/books")
    return response.json()

# 🔌 database dependency
def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


# 🔥 endpoint gabungan (service communication)
@router.get("/users/books")
def user_books():
    return get_books()


# GET ALL USERS
@router.get("/users")
def get_users(db: Session = Depends(get_db)):
    users = db.query(User).all()
    return [{"id": u.id, "name": u.name, "email": u.email} for u in users]


# GET USER BY ID
@router.get("/users/{user_id}")
def get_user(user_id: int, db: Session = Depends(get_db)):
    user = db.query(User).filter(User.id == user_id).first()
    if user is None:
        raise HTTPException(status_code=404, detail="User tidak ditemukan")
    return {"id": user.id, "name": user.name, "email": user.email}


# CREATE USER
@router.post("/users")
def create_user(user: UserSchema, db: Session = Depends(get_db)):
    db_user = User(name=user.username, email=user.email)
    db.add(db_user)
    db.commit()
    db.refresh(db_user)
    return {
        "message": "User berhasil disimpan",
        "data": {"id": db_user.id, "name": db_user.name, "email": db_user.email}
    }


# UPDATE USER
@router.put("/users/{user_id}")
def update_user(user_id: int, user: UserSchema, db: Session = Depends(get_db)):
    db_user = db.query(User).filter(User.id == user_id).first()
    if db_user is None:
        raise HTTPException(status_code=404, detail="User tidak ditemukan")
    
    db_user.name = user.username
    db_user.email = user.email
    db.commit()
    db.refresh(db_user)
    
    return {
        "message": "User berhasil diperbarui",
        "data": {"id": db_user.id, "name": db_user.name, "email": db_user.email}
    }


# DELETE USER
@router.delete("/users/{user_id}")
def delete_user(user_id: int, db: Session = Depends(get_db)):
    db_user = db.query(User).filter(User.id == user_id).first()
    if db_user is None:
        raise HTTPException(status_code=404, detail="User tidak ditemukan")
    
    db.delete(db_user)
    db.commit()
    
    return {"message": "User berhasil dihapus"}