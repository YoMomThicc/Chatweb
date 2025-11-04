const express = require('express');
const http = require('http');
const { Server } = require('socket.io');
const path = require('path');
const { MongoClient, ServerApiVersion } = require('mongodb');
const dotenv = require('dotenv');

// Tải biến môi trường từ tệp .env
dotenv.config();

const app = express();
const server = http.createServer(app);

// Cấu hình Socket.io
// Dùng CORS cho môi trường dev, cho phép mọi nguồn (tên miền)
const io = new Server(server, {
    cors: {
        origin: "*",
        methods: ["GET", "POST"]
    }
});

// --- CƠ SỞ DỮ LIỆU MONGODB ---
const uri = process.env.MONGO_URI; // Lấy chuỗi kết nối từ .env
let db;

// Kết nối MongoDB
async function connectDB() {
    if (!uri) {
        console.error("Lỗi: Không tìm thấy MONGO_URI trong tệp .env. Vui lòng kiểm tra lại!");
        return;
    }
    
    try {
        const client = new MongoClient(uri, {
            serverApi: {
                version: ServerApiVersion.v1,
                strict: true,
                deprecationErrors: true,
            }
        });
        
        await client.connect();
        console.log("MongoDB đã kết nối thành công!");
        db = client.db('chat_app_db'); // Tên cơ sở dữ liệu
        // Đảm bảo tạo chỉ mục cho truy vấn nhanh hơn
        await db.collection('messages').createIndex({ pairId: 1, timestamp: 1 });
        await db.collection('user_keys').createIndex({ userId: 1 }, { unique: true });
    } catch (error) {
        console.error("Lỗi kết nối MongoDB:", error);
    }
}

connectDB();


// --- TRẠNG THÁI ỨNG DỤNG TRONG BỘ NHỚ (IN-MEMORY) ---

// Danh sách người dùng đang hoạt động: { socketId: publicKey }
// Dùng để trao đổi Khóa Công khai E2EE
const activeUsers = {}; 

// Cấu hình phục vụ các tệp tĩnh (HTML, CSS, JS)
app.use(express.static(path.join(__dirname, 'public')));

app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, 'public', 'index.html'));
});


// --- XỬ LÝ KẾT NỐI SOCKET.IO ---
io.on('connection', (socket) => {
    const userId = socket.id;
    console.log(`Người dùng đã kết nối: ${userId}`);

    // Gửi sự kiện người dùng mới kết nối tới tất cả mọi người (trừ chính họ)
    socket.broadcast.emit('user_connected', userId);
    
    // --- 1. QUẢN LÝ KHÓA E2EE ---

    // Client gửi Khóa Công khai của họ lên
    socket.on('set_public_key', async (publicKey) => {
        activeUsers[userId] = publicKey;
        
        // Lưu Khóa Công khai vào DB (Đảm bảo người dùng có thể kết nối lại)
        if (db) {
            await db.collection('user_keys').updateOne(
                { userId: userId },
                { $set: { publicKey: publicKey, lastSeen: new Date() } },
                { upsert: true }
            );
        }
        
        // Gửi danh sách người dùng cập nhật sau khi thiết lập khóa
        io.emit('user_list', Object.keys(activeUsers));
    });

    // Client yêu cầu Khóa Công khai của đối tác
    socket.on('request_partner_public_key', async (partnerId) => {
        let publicKey = activeUsers[partnerId];

        // Nếu đối tác đang online (trong activeUsers)
        if (publicKey) {
            socket.emit('partner_public_key', { partnerId, publicKey });
            return;
        }

        // Nếu đối tác offline, thử tải từ DB
        if (db) {
            const doc = await db.collection('user_keys').findOne({ userId: partnerId });
            if (doc && doc.publicKey) {
                publicKey = doc.publicKey;
                socket.emit('partner_public_key', { partnerId, publicKey });
                return;
            }
        }
        
        // Trường hợp không tìm thấy
        console.log(`Không tìm thấy Khóa Công khai cho đối tác ${partnerId}`);
    });

    // --- 2. QUẢN LÝ CHAT VÀ LỊCH SỬ ---

    // Client yêu cầu danh sách người dùng
    socket.on('request_user_list', () => {
        // Chỉ gửi danh sách những người đã thiết lập Khóa Công khai
        socket.emit('user_list', Object.keys(activeUsers));
    });

    // Client yêu cầu lịch sử chat với đối tác
    socket.on('request_history', async (partnerId) => {
        if (!db) return;

        // Tạo cặp ID duy nhất để truy vấn (ví dụ: A_B hoặc B_A)
        const pairId1 = [userId, partnerId].sort().join('_');
        
        try {
            const history = await db.collection('messages')
                .find({ pairId: pairId1 })
                .sort({ timestamp: 1 })
                .limit(100)
                .toArray();
            
            socket.emit('chat_history', history);
        } catch (error) {
            console.error("Lỗi khi tải lịch sử chat:", error);
            socket.emit('chat_history', []);
        }
    });

    // Client gửi tin nhắn đã mã hóa
    socket.on('send_message', async (message) => {
        const receiverId = message.receiverId;
        const encryptedText = message.encrypted_text; // Dữ liệu đã mã hóa

        // Tạo cặp ID duy nhất
        const pairId = [userId, receiverId].sort().join('_');
        
        const messageDoc = {
            sender: userId,
            receiver: receiverId,
            pairId: pairId,
            encrypted_text: encryptedText, // LƯU DỮ LIỆU MÃ HÓA
            timestamp: new Date()
        };

        // BƯỚC 1: LƯU VÀO DB
        if (db) {
            try {
                await db.collection('messages').insertOne(messageDoc);
            } catch (error) {
                console.error("Lỗi lưu tin nhắn vào DB:", error);
            }
        }

        // BƯỚC 2: GỬI ĐẾN ĐỐI TÁC (và chính mình để cập nhật phiên chat khác)
        // Gửi đến chính người gửi
        socket.emit('new_message', messageDoc);
        
        // Gửi đến người nhận (nếu họ đang online)
        io.to(receiverId).emit('new_message', messageDoc);

        console.log(`[E2EE Message] từ ${userId} tới ${receiverId} đã được chuyển tiếp.`);
    });


    // --- 3. KHI NGƯỜI DÙNG NGẮT KẾT NỐI ---
    socket.on('disconnect', () => {
        console.log(`Người dùng đã ngắt kết nối: ${userId}`);
        delete activeUsers[userId]; // Xóa khỏi danh sách hoạt động
        
        // Gửi thông báo ngắt kết nối
        socket.broadcast.emit('user_disconnected', userId);
        
        // Gửi danh sách người dùng cập nhật
        io.emit('user_list', Object.keys(activeUsers));
    });

});


// --- KHỞI CHẠY MÁY CHỦ ---
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    console.log(`Máy chủ đang lắng nghe tại http://localhost:${PORT}`);
    // Lưu ý: Nếu không thấy kết nối DB, hãy kiểm tra tệp .env và chuỗi kết nối
});
