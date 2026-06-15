import os
import shutil
import subprocess
import tempfile
import uuid
from pathlib import Path

from fastapi import APIRouter, UploadFile, File, HTTPException, BackgroundTasks
from fastapi.responses import FileResponse
from app.api.automation import router as automation_router
from app.api.automation_runs import router as automation_runs_router

router = APIRouter()
router.include_router(automation_runs_router, prefix="/automation-sessions", tags=["Automation Runs"])
router.include_router(automation_router, prefix="/automation-sessions", tags=["Automation"])



def cleanup_temp_dir(tmp_dir: str):
    """Deletes the temporary directory and all its contents."""
    path = Path(tmp_dir)
    if path.exists() and path.is_dir():
        shutil.rmtree(path)


@router.post("/convert/pdf-to-docx")
def pdf_to_docx(background_tasks: BackgroundTasks, file: UploadFile = File(...)):
    """Convert PDF -> DOCX using LibreOffice in Linux.

    Requires:
      - libreoffice (soffice) binary present in PATH
      - the worker to run in an environment with libreoffice installed
    """
    if not file.filename:
        raise HTTPException(status_code=400, detail="Missing filename")

    if not file.filename.lower().endswith(".pdf"):
        raise HTTPException(status_code=400, detail="Invalid file type. Please upload a PDF.")

    tmp_dir = tempfile.mkdtemp(prefix="pdf2docx_")
    tmp_path = Path(tmp_dir)

    try:
        in_path = tmp_path / f"{uuid.uuid4()}.pdf"

        with in_path.open("wb") as f:
            shutil.copyfileobj(file.file, f)

        # Convert: libreoffice --headless --convert-to docx --outdir <dir> <file>
        cmd = [
            "soffice",
            "--headless",
            "--nologo",
            "--nofirststartwizard",
            "--convert-to",
            "docx",
            "--outdir",
            str(tmp_path),
            str(in_path),
        ]
        proc = subprocess.run(cmd, capture_output=True, text=True)
        if proc.returncode != 0:
            cleanup_temp_dir(tmp_dir)
            raise HTTPException(
                status_code=500,
                detail={
                    "message": "LibreOffice conversion failed",
                    "stderr": proc.stderr[-2000:],
                },
            )

        # LibreOffice outputs: <basename>.docx
        out_path = tmp_path / f"{in_path.stem}.docx"
        if not out_path.exists():
            cleanup_temp_dir(tmp_dir)
            raise HTTPException(
                status_code=500,
                detail="Conversion failed: output DOCX was not found. Check libreoffice/soffice installation and logs.",
            )

        download_name = Path(file.filename).with_suffix(".docx").name
        
        # Schedule the directory for deletion AFTER the response is sent
        background_tasks.add_task(cleanup_temp_dir, tmp_dir)

        return FileResponse(
            str(out_path),
            media_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
            filename=download_name,
        )
    except Exception as e:
        cleanup_temp_dir(tmp_dir)
        if isinstance(e, HTTPException):
            raise e
        raise HTTPException(status_code=500, detail=str(e))
