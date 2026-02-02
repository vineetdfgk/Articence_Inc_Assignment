from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from app.api.routes import router as api_router

app = FastAPI(title="Call Center Stream API", version="1.0.0")

app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/")
async def read_index():
    return FileResponse("static/index.html")

app.include_router(api_router, prefix="/v1")

@app.get("/health")
async def health_check():
    return {"status": "ok"}
