from fastapi import APIRouter

from .history import router as history_router
from .runtime import router as runtime_router

router = APIRouter(prefix="/database")
router.include_router(runtime_router)
router.include_router(history_router)
