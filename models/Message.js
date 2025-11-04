// Message.js
const mongoose = require('mongoose');

// Định nghĩa cấu trúc (Schema) của một tin nhắn
const MessageSchema = new mongoose.Schema({
    user: {
        type: String,
        required: true, // Bắt buộc phải có
        trim: true
    },
    text: {
        type: String,
        required: true,
        trim: true
    },
    // Chúng ta sẽ để MongoDB tự quản lý timestamp
    // Bằng cách sử dụng thuộc tính 'timestamps'
}, {
    timestamps: true // Tự động thêm 'createdAt' và 'updatedAt'
});

// Tạo Model từ Schema
const Message = mongoose.model('Message', MessageSchema);

module.exports = Message;
