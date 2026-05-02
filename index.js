require('dotenv').config();

const express = require('express');

const app = express();

const server = require('http').createServer(app);

const io = require('socket.io')(server, {
    cors: { origin: "*" }
});

const Redis = require('ioredis');

// Create a separate Redis connection for pub/sub (required by Redis)
const redis = new Redis({
  host: process.env.REDIS_HOST,
  port: parseInt(process.env.REDIS_PORT),
  username: process.env.REDIS_USERNAME,
  password: process.env.REDIS_PASSWORD
});

let chatRooms = {};

redis.subscribe('mgmm_chat:message_channel');

redis.on('message', (channel, message) => {
    console.log('✅ Message received!');
    console.log('Channel:', channel);
    try {
        const { data } = JSON.parse(message);
        console.log(data);

        const users = chatRooms[data.room_id];

        if(users) {
            const receiverExists = users.find(u => u.userId == data.receiver_id);

            if (receiverExists) {
                data.is_read = true;
            }
        }

        if (data.sent_by === 'member') {
            io.emit(`receiveMessageFromMember:${data.receiver_id}`, data);
        }

        // Broadcast to Socket.IO clients (use room_id snake_case from Laravel)
        io.emit(`${data.room_id}:receiveMessage`, data);
    } catch (e) {
        console.error('Error parsing message:', e);
        // io.emit('message', { raw: message });
    }
});

io.on('connection', (socket) => {
    console.log('Someone is connect');

    socket.on('joinRoom', ({ roomId, userId }) => {
        console.log(roomId);
        socket.join(roomId);

        if (chatRooms[roomId]) {
            chatRooms[roomId].push({ socket_id: socket.id, userId });
        } else {
            chatRooms[roomId] = [
                { socket_id: socket.id, userId }
            ];
        }

        // Send room users to the joining user directly
        setTimeout(() => {
          socket.emit('userJoined', chatRooms[roomId]);
        }, 100);

        // Broadcast to others that someone joined
        socket.broadcast.to(roomId).emit('userJoined', chatRooms[roomId]);
    });


    socket.on('disconnect', () => {
        const found = Object.entries(chatRooms)
            .find(
                ([k, v]) => v.some(data => data.socket_id === socket.id)
            );

        if (found) {
            const [roomId, users] = found;
            chatRooms[roomId] = users.filter(user => user.socket_id !== socket.id);

            // Remove empty rooms
            if (chatRooms[roomId].length === 0) {
                delete chatRooms[roomId];
            } else {
                socket.broadcast.to(roomId).emit('userLeft', chatRooms[roomId]);
            }
        }
    })

});


app.get('/test', (req, res) => {
    res.send('This is testing');
});

const port = process.env.PORT || 3000;
server.listen(port, () => console.log(`Listening on port ${port}`));
