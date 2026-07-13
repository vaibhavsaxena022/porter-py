from fastapi import APIRouter, Depends
import logging

from porter.facade.porter_facade import PorterFacade
from porter.helper.response_wrapper import ResponseWrapper

router = APIRouter(
    prefix="/porter",
    tags=["PORTER"]
)

log = logging.getLogger("PorterController")

@router.post("/close-consumers", response_model=ResponseWrapper[bool])
def close_consumers(porter_facade: PorterFacade = Depends()):
    log.info("inside closeConsumers")

    try:
        porter_facade.close_consumers()
        return ResponseWrapper(success=True, data=True)
    except Exception as ex:
        log.error(f"Error inside closeConsumers {ex}", exc_info=True)
        return ResponseWrapper(success=False, data=False)
