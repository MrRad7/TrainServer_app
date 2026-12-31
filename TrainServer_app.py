'''Web application for the Trainserver.'''
# Version 6.0
# December 23, 2026


# 
# Using UV for isolation and packaging.
# Using FastAPI, nginx, uvicorn for speed and separation.
# Using built-in Server Side Events
#

import sys
import asyncio
import json
import logging

#from original version
import threading
import time
import random
import RPi.GPIO as GPIO
import uuid
import ping3
import ring_buffer as rb

#from fastapi.sse import EventSourceResponse, ServerSentEvent
#for testing
from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any, AsyncGenerator

#import pika  #pika is for rabbitMQ
import aio_pika
import signal
import uvicorn
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, StreamingResponse, FileResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel, Field, Json
from configparser import ConfigParser


LOG_LEVEL = logging.DEBUG
LOG_FILENAME = '/var/log/TrainServer/TrainServer_app.log'

logger = logging.getLogger(__name__)  

stop_event = threading.Event() #used to stop threads
shutdown_event = asyncio.Event()



# Constants
VALID_COMMANDS = ['lights', 'power', 'mode']



RABBITMQ_URL = "amqp://guest:guest@localhost:5672/"


message_queue = asyncio.Queue(maxsize=5)  #internal message queue
STATUS_QUEUE = "train_status_queue"
COMMAND_QUEUE = "train_command_queue"




async def queue_exists(
    connection: aio_pika.abc.AbstractConnection, queue_name: str
) -> bool:
    # Open a dedicated channel because a failed check closes the channel
    channel = await connection.channel()
    try:
        # ensure=True is a shortcut for declare_queue(..., passive=True)
        await channel.get_queue(queue_name, ensure=True)
        return True
    except aio_pika.exceptions.ChannelClosed:
        return False
    finally:
        if not channel.is_closed:
            await channel.close()


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Establish a robust connection and channel on startup
    app.state.connection = await aio_pika.connect_robust(RABBITMQ_URL)
    app.state.channel = await app.state.connection.channel()
    await app.state.channel.set_qos(prefetch_count=1)
    
    
    
    # Declare the queue so it exists before publishing
    # These are created in TrainServer
    #await app.state.channel.declare_queue(STATUS_QUEUE, passive=True, arguments=arguments)
    #await app.state.channel.declare_queue(COMMAND_QUEUE, passive=True)
     
    # Launch the consumer loop as a background task
    # This gets messages from the queue to send via SSE
    consumer_task = asyncio.create_task(consume_messages(app.state.channel,STATUS_QUEUE))
    
    main_task = asyncio.create_task(main())
    
    yield #application runs here
    
    # Cleanly close on shutdown
    logger.info("Shutting down!")
    consumer_task.cancel()
    #await rabbitmq.channel.close()
    #await rabbitmq.connection.close()
    
    
    


    
    
    
# declare and configure the FastAPI app  
app = FastAPI(lifespan=lifespan, title="TrainServer_app")

favicon_path = "static/favicon.ico"

# Mount the static directory
app.mount("/static", StaticFiles(directory="static"), name="static")

# Point to the directory containing your HTML files
templates = Jinja2Templates(directory="templates")

# Allow frontend to connect cross-origin if necessary
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_headers=["*"],
)





class MessagePayload(BaseModel):
    '''Pydantic model for status messages.'''
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    message_type: str
    # Tries to parse as JSON first; falls back to str if invalid JSON
    message_value: Json[Any] | str = Field(union_mode="left_to_right")






# 1. Consumer Logic (Runs in the background)
async def consume_messages(channel: aio_pika.abc.AbstractChannel, queue_name):
    logger.debug("In consume_messages.")
    #queue = await channel.declare_queue(queue_name, durable=True)
    queue = await channel.declare_queue(queue_name, passive=True)
    
    logger.debug(f"Is message_queue full: {message_queue.full()}")  # Output: True
    
    ringBuffer = rb.RingBuffer(10) #ring buffer for eliminating duplicate messages
    myq = ringBuffer.returnQueue()
    logger.debug(f"RingBuffer: {myq}")
    
    try:
        async with queue.iterator(timeout=30) as queue_iter:
            async for message in queue_iter:
                # Automatically acknowledges the message if no exception occurs
                #print(f"MESSAGE: {message}")
                try:
                    async with message.process():
                        #print(f"DATA: {json.loads(message.body.decode())}")
                        try:
                            if not is_valid_json(message.body.decode()):
                                logger.error(f"Message is not valid JSON: {message}")
                                return
                            data = json.loads(message.body.decode())
                            #process duplicated messages here!!!
                            #print(f"[Consumer {queue_name}] Received and processed: {data}")
                            #print(f"TS: {data['timestamp']}")
                            
                            if ringBuffer.hasItem(data['timestamp']):
                                logger.warning("Duplicate TS!!!")
                            else:
                                ringBuffer.enqueue(data['timestamp'])
                                
                                try:
                                    await message_queue.put(data)  #place on local queue for processing.
                                    #asyncio.wait_for(message_queue.put(data), timeout=2.0)
                                except ValueError as e:
                                    logger.error("Error with Queue {e}")
                                
                                
                        except ValueError as e:
                            logger.error(f"Bad data: {message} {e}")
                except ValueError as e:
                    # Handle bad data without breaking the iterator loop
                    logger.error(f"Invalid message format, discarded: {e}")
    except ValueError as e:
        logger.error(f"Bad value in consume_messages: {e}")
        await message_queue.put("BAD DATA") 
    except asyncio.CancelledError:
        logger.error("consume_messages worker cleanly cancelled during shutdown.")
                
                
                


  
    
    





class BackgroundServer(uvicorn.Server):
    '''Used when during testing, not as part of a systemd service. '''
    def install_signal_handlers(self):
        pass

    #@contextlib.contextmanager
    def run_in_thread(self):
        thread = threading.Thread(target=self.run, daemon=True)
        thread.start()
        '''
        try:
          while not self.started:
            time.sleep(0.05)
          yield
        finally:
          self.should_exit = True
          thread.join()
        '''  
        while not self.started:
            time.sleep(0.05)
            
        return thread



class ManualRpcClient:
    ''' A Manual RPC Client for connections to RabbitMQ.  Allows for query and response. '''
    def __init__(self, connection: aio_pika.abc.AbstractRobustConnection):
        self.connection = connection
        self.channel: aio_pika.abc.AbstractChannel | None = None
        self.callback_queue: aio_pika.abc.AbstractQueue | None = None
        self.futures: dict[str, asyncio.Future] = {}

    async def connect(self) -> None:
        self.channel = await self.connection.channel()
        # Empty string lets RabbitMQ generate a unique, exclusive callback queue
        self.callback_queue = await self.channel.declare_queue(exclusive=True)
        await self.callback_queue.consume(self._on_response, no_ack=False)

    async def _on_response(
        self, message: aio_pika.abc.AbstractIncomingMessage
    ) -> None:
        if message.correlation_id in self.futures:
            future = self.futures.pop(message.correlation_id)
            if not future.done():
                future.set_result(message.body.decode())

    async def call(self, payload: str, routing_key: str, timeout: float = 10.0, exchange_name: str = '') -> str:
        correlation_id = str(uuid.uuid4())
        loop = asyncio.get_running_loop()
        future = loop.create_future()
        self.futures[correlation_id] = future

        
        # Use default_exchange if exchange_name is empty, otherwise get the declared exchange
        exchange = (
            self.channel.default_exchange
            if not exchange_name
            else await self.channel.get_exchange(exchange_name)
        )


        await exchange.publish(
            aio_pika.Message(
                body=payload.encode(),
                correlation_id=correlation_id,
                reply_to=self.callback_queue.name,
            ),
            routing_key=routing_key, #pass custom routing key here
        )

        try:
            return await asyncio.wait_for(future, timeout=timeout)
        finally:
            # Clean up the future if a timeout occurs
            self.futures.pop(correlation_id, None)
            
            
def is_valid_json(json_string):
  try:
    json.loads(json_string)
    return True
  except json.JSONDecodeError:
    return False
        
        
        
async def publish_message(message: str, queue_name: str = STATUS_QUEUE):
    '''Write message to the appropriate RabbitMQ queue.'''
    '''Message should be JSON'''
    ''' app.state is global '''
    
    if not is_valid_json(message):
        logger.error(f"Message is not valid JSON: {message}")
        return
    
    # publish to aoi_pika queue    
    logger.debug(f"Publishing: {message}")
    #connection = await aio_pika.connect_robust("amqp://guest:guest@localhost/")
    #channel = await app.state.connection.channel()
    await app.state.channel.default_exchange.publish(
        aio_pika.Message(body=message.encode()), routing_key=queue_name
    )
    
       


'''
# not currently used
@app.post("/publish/")
async def publish(msg: str):
    await publish_message(msg, queue_name)
    return {"status": "published"}
 '''   
    
   
                    
    

        
        

async def event_generator():
    """Reads from message_queue and sends as a  stream of server events (SSE)."""
    try:
        while not shutdown_event.is_set():
            # 1. Simulate data pulling or processing delay
            #await asyncio.sleep(2)

            '''
            # 2. Format payload
            payload = {
                "timestamp": time.strftime("%H:%M:%S"),
                "status": "Active",
                "message": "Live updates from Python server"
            }
            '''
            
            # 3. Format the data string strictly as required by the SSE specifi>
            # It must start with 'data: ', followed by the stringified payload,>
            try:
                item = await asyncio.wait_for(message_queue.get(), timeout=5.0)
            except asyncio.TimeoutError:
                logger.error("Timed out waiting for a message in message_queue.")
                continue
                
            #item = item + '\n\n'
            logger.debug(f"ITEM: {item}")
            
            #yield f"data: {json.dumps(payload)}\n\n"
            if shutdown_event.is_set():
                # Signal the client to close before returning
                logger.info(f"Trying to shutdown SSE.")
                yield "event: close\ndata: Stream finished\n\n"
            else:
                yield f"data: {json.dumps(item)}\n\n"

    except asyncio.CancelledError:
        # Triggers cleanly when the user closes the browser tab or disconnects
        logger.debug("Client disconnected.")




        
        
@app.get("/stream")
async def stream_events():
    ''' Route to start the SSE '''    
    return StreamingResponse(event_generator(), media_type="text/event-stream")


'''
@app.get("/", response_class=HTMLResponse)
async def read_item(request: Request):
    # Pass the required 'request' object and any context data
    return templates.TemplateResponse(
        name="fastapi-front.html", 
        context={"request": request, "message": "Hello from FastAPI!"}
    )
'''

@app.get("/", response_class=HTMLResponse)
async def read_item(request: Request):
    # Context must always include the incoming "request" key-value pair
    #context = {"request": request, "id": id, "name": "Mjolnir Hammer"}
    context = {}
    return templates.TemplateResponse(request=request, name="jq2.html", context=context)



@app.post("/power/{power_state}/")
async def toggle_power(
    power_state: str,          # Recognized as a Path parameter
):
    if power_state == "ON":
        logger.info("Power ON")
        await command_wrapper("power", "on")
    elif power_state == "OFF":
        logger.info("Power OFF")
        await command_wrapper("power", "off")
    else:
        logger.error("ERROR in toggle_power")
        return "ERROR in toggle_power"
            
    return "OK"
    


@app.post("/lights/{light_state}/")
async def toggle_lights(
    light_state: str,          # Recognized as a Path parameter
):
    if light_state == "ON":
        logger.info("Lights ON")
        await command_wrapper("lights", "on")
    elif light_state == "OFF":
        logger.info("Lights OFF")
        await command_wrapper("lights", "off")
    else:
        logger.error("ERROR in toggle_lights")
        return "ERROR in toggle_lights"
            
    return "OK"



@app.get("/favicon.ico", include_in_schema=False)
async def favicon():
    return FileResponse(favicon_path)
    
    


async def command_wrapper(mycommand, value=None) -> None:
    logger.debug("Command = %s  value= %s ", (mycommand), (value))
    #command_json = json.dumps({"command" : str(mycommand), "value" : str(value)  }, sort_keys=True)
    command_json = {"command" : str(mycommand), "value" : str(value)}
    
    logger.debug(f"Command_json: {command_json}")
    
    if mycommand not in VALID_COMMANDS:  #don't process unknown commands!
        logger.error(f"Invalid Command: {command_json}") 
        return
    
    msg_type = str(mycommand)
    '''    
    if mycommand == "status":
        msg_type = "relay_status"
    elif mycommand == "all_relays_off":
        msg_type = "all_relays_off"
    elif mycommand == "lights":
        msg_type = "lights"
    else:
        msg_type = "other"
    '''
        
    #connect to rabbitmq and get response
    command_connection = await aio_pika.connect_robust("amqp://guest:guest@localhost/")
            
    async with command_connection:
        rpc_client = ManualRpcClient(command_connection)
        await rpc_client.connect()

        #command_json = {"command": "status", "value": "n"}
        try:
            response = await rpc_client.call(json.dumps(command_json), COMMAND_QUEUE)
        except asyncio.TimeoutError:
        # Raised when expiration/wait_for passes without a reply
            logger.error(f"RPC call timed out: worker took too long or queue has no consumers. {command_json}")
            return "Command_Wrapper failed with command: {command_json}"
        except aio_pika.patterns.rpc.JsonRPCError as e:
            # JsonRPC wraps remote exceptions in JsonRPCError with error details in e.args
            logger.error(f"Remote worker raised an exception: {e.args}")
        except ZeroDivisionError:
            # Standard RPC (pickle-based) re-raises the exact exception class
            logger.error("Remote worker attempted division by zero.")
        except aio_pika.exceptions.AMQPException as e:
            # Connection or channel dropped mid-call
            logger.error(f"RabbitMQ broker error: {e}")    
            
            
            
        logger.debug(f" [.] Got response: {response}")
        message = MessagePayload(message_type=msg_type, message_value=response)
        #print(f"Response info:  {type(response)}")
        await publish_message(message.model_dump_json())

    


async def outputFunction(data):
    '''This is for publishing generic data.'''
    '''This is for backward compatibility temporarily.'''
    # data needs to be a string!
    data = str(data.replace("'", '"')) #replace single quotes with double quotes
    
    message = MessagePayload(message_type='info', message_value=data)
    try:
        await publish_message(message.model_dump_json())
    except ValueError as e:
        logger.error(f"Error in outputFunction: {e}")
        
    




async def main() -> None:    
    print("Starting the server.")
    
    '''
    config = uvicorn.Config(app, host="127.0.0.1", port=8000, log_level="debug", timeout_keep_alive=5)
    #server = BackgroundServer(config=config)

    server = uvicorn.Server(config)
    await server.serve()
    '''
    
    # Start server in the background
    #server_thread = server.run_in_thread()
    print("Server is running in the background!")
    
    # --- Run your main thread logic or tests here ---
    time.sleep(3)

    
    
    #log_filename = parser.get('train_server', 'log_filename')
    log_filename = LOG_FILENAME
    
    #log_level = parser.get('train_server', 'log_level')
    log_level = LOG_LEVEL
    
    
    #numeric_level = getattr(logging, log_level.upper(), 10)
    
    #print(f"numeric_level type = {type(numeric_level)}")
    #print("NUMERIC_LEVEL=",numeric_level, file=sys.stderr)
    print(f"Logging to:{LOG_FILENAME}")

    
    LOG_FORMAT ="%(asctime)s [%(levelname)s] %(name)s %(lineno)s: %(message)s"
    
    try:
        logging.basicConfig( 
            level=LOG_LEVEL,
            format=LOG_FORMAT,
            handlers=[
                logging.FileHandler(LOG_FILENAME, encoding="utf-8"),
                logging.StreamHandler(sys.stdout),
                ],
            )
            
    except IOError:
        print("Could not open log file:", LOG_FILENAME, file=sys.stderr)
        print("Exiting.", file=sys.stderr)
        sys.exit()
        
     
     
    logger.info("Starting TrainServer_app.")
    
    
     # Reduce pika logging
    logging.getLogger("aio_pika").setLevel(logging.WARNING)
    logging.getLogger("aiormq").setLevel(logging.WARNING)
    
    
   
    
    
    
    # THIS IS THE MAIN PROCESSING LOOP!
    try:
        while not shutdown_event.is_set(): # this is the main loop
            #print("HELLO")
            
            message = MessagePayload(message_type='info', message_value='MIKE')
            await publish_message(message.model_dump_json())
            
            #command = {"command": "status", "value": "n"}
            #await command_wrapper("status", "n")
            
            #await command_wrapper("lights", "on")
            
            
                  
            await asyncio.sleep(2)
            
    
    except asyncio.CancelledError:
        print("Main routine cancelled.")
        logger.info("Main routine cancelled.")
    finally:
        # 3. Final fallback cleanup for anything outside context managers
        # Gracefully shut down the server
        #await message_queue.join()
        #server.should_exit = True
        #server_thread.join()
        #await command_connection.close()
        print("Server stopped.")
        print("Final synchronous/asynchronous cleanup complete.")
        logger.info("Server stopped.")
        logger.info("Final synchronous/asynchronous cleanup complete.")
        





if __name__ == "__main__":
    #import uvicorn
    #uvicorn.run(app, host="127.0.0.1", port=8000)

    #main() is started from FastAPI's lifespan
    print("Server should be started with uvicorn:  uv run uvicorn TrainServer_app:app --host 0.0.0.0 --port 8000")
    
    
   
       
    

    
