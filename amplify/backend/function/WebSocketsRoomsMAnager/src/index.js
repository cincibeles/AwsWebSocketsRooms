

/**
 * @type {import('@types/aws-lambda').APIGatewayProxyHandler}
 */

import { default as fetch, Request } from 'node-fetch';
import AWS from 'aws-sdk';

const client = new AWS.ApiGatewayManagementApi({ endpoint: process.env.API_GATEWAY });

// --------------- CONSTANTS ----------------------
const GRAPHQL_ENDPOINT = process.env.GRAPHQL_ENDPOINT;
const GRAPHQL_API_KEY = process.env.GRAPHQL_APIKEY;

// --------------- HELPERS ----------------------
const gFetch = async (query) => {
  const options = {
    method: 'POST',
    headers: {
      'x-api-key': GRAPHQL_API_KEY,
      'Content-Type': 'application/json'
    },
    body: JSON.stringify({ query })
  };
  console.log(`'REQUEST ${JSON.stringify(options)}`);
  const request = new Request(GRAPHQL_ENDPOINT, options);
  let statusCode = 200;
  let body;
  let response;
  try {
    response = await fetch(request);
    body = await response.json();
    console.log(`'RESPONSE ${JSON.stringify(body)}`);
    if (body.errors) statusCode = 400;
    else return body;
  } catch (error) {}
  return false;
}

function simpleHash(str) {
  let hash = 0;
  for (let i = 0; i < str.length; i++) {
    const char = str.charCodeAt(i);
    hash = (hash << 5) - hash + char;
    hash |= 0; // Convert to 32bit integer
  }
  return hash.toString();
}
function getDeterministicId(ids) {
  // Ordenar los IDs para asegurar que el orden no afecte el resultado
  const sortedIds = [...ids].sort();
  const combinedString = sortedIds.join('');
  // El resultado será el mismo para el mismo conjunto de ids de entrada
  return simpleHash(combinedString); 
}

const sendToOne = async (id, body)=>{
    try{
        await client.postToConnection({
            ConnectionId: id,
            Data: Buffer.from(JSON.stringify(body))
        }).promise();
    }catch(err){ console.log(err) }
}
const sendToAll = async (ids, body)=>{
    const all = ids.map(i => sendToOne(i, body));
    return Promise.all(all);
}


// --------------- HANDLER ----------------------
export const handler = async (event, context, callback) => {
    //console.log(`EVENT: ${JSON.stringify(event)}`);
    const connectionId = event.requestContext.connectionId;
    const routeKey = event.requestContext.routeKey;
    
    switch(routeKey){
        case "$connect":
            await gFetch(`mutation MyMutation { createConnection(input: {id: "${connectionId}", joinAt:0}){id} }`);
            break;
        case "$disconnect":
            var data = await gFetch(`query MyQuery { getConnection(id: "${connectionId}"){queue room {id Connections {items {id queue}}}} }`);
            var roomData = data?.data?.getConnection?.room;
            var roomConnectionsLength = roomData?.Connections?.items?.length || 0;
            if(roomConnectionsLength){
            await gFetch("mutation MyMutation {" +
                roomData.Connections.items.map((_,i)=>`itemA${i}: deleteQueue(input: {id: "${_.queue}"}){ id }`).join(",") +
                roomData.Connections.items.map((_,i)=>`itemB${i}: updateConnection(input: {id: "${_.id}", queue:null}){ id }`).join(",") +
                "}");
            }else await gFetch(`mutation MyMutation {deleteQueue(input: {id: "${data?.data?.getConnection.queue}"}){ id }}`);
            if(roomConnectionsLength == 1) await gFetch(`mutation MyMutation { deleteRoom(input: {id: "${roomData.id}"}){ id } }`);
            if(roomConnectionsLength > 1) await sendToAll(roomData.Connections.items.filter(_=>_.id!=connectionId).map(_=>_.id), {type:"leave", conn:connectionId}); 
            await gFetch(`mutation MyMutation { deleteConnection(input: {id: "${connectionId}"}){ id } }`);
            break;
        case "$default":
            let body = {};
            try { if(event.body) body = JSON.parse(event.body); } catch (err){ }
            //console.log(">> "+ JSON.stringify(body));
            switch(body.type){
                case "joinPublic":
                    // si está en otra sala notifica su salida
                    var data = await gFetch(`query MyQuery { getConnection(id: "${connectionId}"){queue room {id Connections {items {id}}}} }`);
                    if(data?.data?.getConnection?.queue){ await sendToOne(connectionId, {error:"queue bussy"}); return; };
                    var room = data?.data?.getConnection?.room;
                    if(room){
                        if(room?.Connections?.items?.length)
                            await sendToAll( room.Connections.items.filter(_=>_.id!=connectionId).map(_=>_.id), {type:"leave", conn:connectionId} );
                        await gFetch(`mutation MyMutation { updateConnection(input: {id: "${connectionId}", roomID: null }){ id } }`);
                    }
                    // lo insera en la cola de espera
                    var id = `${Date.now()}_${connectionId}`;
                    await gFetch(`mutation MyMutation {
                        createQueue(input: {id: "${id}", prefix:"${body.prefix}", roomSize:${body.size}, connection:"${connectionId}"}){id}
                        updateConnection(input: {id: "${connectionId}", queue: "${id}"}){ id }
                    }`);
                    var data = await gFetch(`query MyQuery { listQueues(
                            filter: {and: {prefix: {eq: "${body.prefix}"}, and: {roomSize: {eq: ${body.size}}}}}, limit: 1000
                        ){items {id, prefix, roomSize, connection }} }`);
                    var items = data.data.listQueues.items.filter(_=>_.prefix == body.prefix && _.roomSize == body.size).sort((a,b)=>a.id.localeCompare(b.id));
                    //console.log(">>", JSON.stringify(items));
                    // toma los registros en paquetes de tamaño body.size
                    for(var i=0; i<items.length; i+=body.size){
                        var elmts = items.slice(i, i+body.size); console.log(">>", JSON.stringify(elmts));
                        // si el paquete no está lleno lo pasa de largo
                        if(elmts.length < body.size) break;
                        // define el id del room deterministicamente
                        var roomID = getDeterministicId(elmts.map(_=>_.connection));
                        var mutation = await gFetch(`mutation MyMutation { createRoom(input: {id: "${roomID}", size:${body.size}}){id} }`);
                        // de modo que si sí se crea, inserta las conecciones
                        if(mutation.data?.createRoom?.id){
                            var connsConfirmed = [];
                            for(var j=0; j<elmts.length; j++){
                                var success = await gFetch(`mutation MyMutation { updateConnection(input: {id: "${elmts[j].connection}", roomID: "${roomID}", joinAt:${j}}){ id joinAt } }`);
                                if(success.data?.updateConnection?.id) connsConfirmed.push(success.data.updateConnection);
                            }
                            var sentToAllValue = connsConfirmed.reduce((a,_)=>{ a.key.push(_.id); a.sort.push(_.joinAt); return a; }, {key:[], sort:[]});
                            await sendToAll( connsConfirmed.map(_=>_.id), {type:"join", "conns":sentToAllValue, "seed": Math.random()*999999});
                            await gFetch("mutation MyMutation {" +
                                elmts.map((_,i)=>`itemA${i}: deleteQueue(input: {id: "${_.id}"}){ id }`).join(",") +
                                elmts.map((_,i)=>`itemB${i}: updateConnection(input: {id: "${_.connection}", queue:null}){ id }`).join(",") +
                                "}");
                        }
                    }
                    break;
                case "joinPrivate":
                    var data = await gFetch(`query MyQuery { getConnection(id: "${connectionId}"){room {id Connections {items {id}}}} }`);
                    var room = data?.data?.getConnection?.room;
                    var roomId = body.prefix + body.data;
                    if(room?.id == roomId) break;
                    if(room?.Connections?.items?.length)
                        await sendToAll( room.Connections.items.filter(_=>_.id!=connectionId).map(_=>_.id), {type:"leave", conn:connectionId} );
                    var data = await gFetch(`query MyQuery { getRoom(id: "${roomId}"){id Connections {items {id}}} }`);
                    var room = data?.data?.getRoom;
                    if(!room?.id) await gFetch(`mutation MyMutation { createRoom(input: {id: "${roomId}"}){id} }`);
                    var joinAt = ~~(Date.now()/1000);
                    await gFetch(`mutation MyMutation { updateConnection(input: {id: "${connectionId}", roomID: "${roomId}", joinAt:${joinAt}}){ id } }`);
                    if(room?.Connections?.items?.length){
                        await sendToAll( room.Connections.items.map(_=>_.id), {type:"join", "conns":{key:[connectionId], sort:[joinAt]}} );
                        await sendToOne(connectionId, {type:"join", "conns":room.Connections.items.reduce((a,_)=>{ a.key.push(_.id); a.sort.push(_.joinAt); return a; }, {key:[], sort:[]}) });
                    }else await sendToOne(connectionId, {type:"join", "conns":{key:[connectionId], sort:[joinAt]} });
                    break;
                case "data":
                    var data = await gFetch(`query MyQuery { getConnection(id: "${connectionId}"){room {Connections {items {id}}}} }`);
                    var room = data?.data?.getConnection?.room;
                    var target = body?.target?.length && room.Connections.items.filter(_=>body.target.indexOf(_.id).length>=0).map(_=>_.id) || room.Connections.items.map(_=>_.id);
                    await sendToAll( target, {type:"data", data:body.data, conn:connectionId} );
                    break;
                case "me":
                    //console.log(">> me", connectionId);
                    await sendToOne(connectionId, {type:"me", conn:connectionId });
                    break
            }
            break;
    }
    
    return {
        statusCode: 200,
    //  Uncomment below to enable CORS requests
    //  headers: {
    //      "Access-Control-Allow-Origin": "*",
    //      "Access-Control-Allow-Headers": "*"
    //  },
        body: JSON.stringify('Hello from Lambda!'),
    };
};
