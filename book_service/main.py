from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from pymongo import MongoClient
from bson import ObjectId
import os

from rabbitmq import publish_event

app = FastAPI(title="Book Service")

MONGO_URL = os.getenv("MONGO_URL", "mongodb://localhost:27017")
client = MongoClient(MONGO_URL)
db = client["book_db"]
book_collection = db["books"]


class BookCreate(BaseModel):
    title: str
    author: str
    year: int | None = None
    user_id: str | None = None


def serialize_book(book: dict):
    if book is None:
        return None

    book = dict(book)
    book["id"] = str(book.pop("_id")) if "_id" in book else book.get("id")
    return book


@app.get("/")
def root():
    return {"message": "Book Service Running"}


@app.get("/health")
def health():
    return {"status": "healthy", "mongo": MONGO_URL}


@app.get("/api/books")
def get_books():
    books = [serialize_book(book) for book in book_collection.find({}, sort=[("_id", -1)])]
    return books


@app.get("/api/books/{book_id}")
def get_book(book_id: str):
    book = book_collection.find_one({"id": book_id})
    if book is None:
        raise HTTPException(status_code=404, detail="Buku tidak ditemukan")
    return serialize_book(book)


@app.post("/api/books")
def create_book(payload: BookCreate):
    book_doc = {
        "title": payload.title.strip(),
        "author": payload.author.strip(),
        "year": payload.year,
        "user_id": payload.user_id,
    }
    result = book_collection.insert_one(book_doc)
    book_id = str(result.inserted_id)

    publish_event(
        "book.created",
        {
            "book_id": book_id,
            "title": payload.title.strip(),
            "author": payload.author.strip(),
            "year": payload.year,
            "user_id": payload.user_id,
        },
    )

    return {
        "title": payload.title.strip(),
        "author": payload.author.strip(),
        "year": payload.year,
        "user_id": payload.user_id,
        "id": book_id,
    }


@app.delete("/api/books/{book_id}")
def delete_book(book_id: str):
    try:
        oid = ObjectId(book_id)
    except Exception:
        raise HTTPException(status_code=404, detail="Buku tidak ditemukan")

    result = book_collection.delete_one({"_id": oid})
    if result.deleted_count == 0:
        raise HTTPException(status_code=404, detail="Buku tidak ditemukan")

    publish_event(
        "book.deleted",
        {
            "book_id": book_id,
        },
    )

    return {"id": book_id, "deleted": True}
