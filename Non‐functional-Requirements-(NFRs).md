**Non-functional Requirements (NFRs)** หรือ ข้อกำหนดที่ไม่ใช่การทำงาน คือ คุณสมบัติหรือข้อจำกัดของระบบที่กำหนดว่าระบบควรทำงานภายใต้เงื่อนไขใดและมีคุณภาพอย่างไร NFRs สามารถแบ่งออกเป็น 2 หมวดหลัก คือ Execution qualities (คุณสมบัติที่สังเกตได้ขณะทำงาน) และ Evolution qualities (คุณสมบัติที่เกี่ยวกับการพัฒนาและบำรุงรักษา)Non-functional Requirements (NFRs) เป็นข้อกำหนดที่สำคัญมากในการพัฒนาซอฟต์แวร์ เพราะเป็นตัวกำหนดคุณภาพและประสบการณ์การใช้งานของระบบ 

หมวดหมู่หลักของ NFRs ได้แก่:

**1. Performance** - เวลาตอบสนอง, throughput, resource usage
**2. Scalability** - ความสามารถขยายระบบ
**3. Reliability** - uptime, availability, recovery time
**4. Security** - การรักษาความปลอดภัยข้อมูล
**5. Usability** - ความง่ายในการใช้งาน
**6. Maintainability** - ความง่ายในการบำรุงรักษา
**7. Compatibility** - ความเข้ากันได้กับระบบอื่น
**8. Capacity** - ความจุของระบบ
**9. Compliance** - การปฏิบัติตามกฎระเบียบ
**10. Environmental** - สภาพแวดล้อมการติดตั้ง

การกำหนด NFRs ที่ดีต้อง:
- **วัดได้** (Measurable)
- **เฉพาะเจาะจง** (Specific)  
- **ทำได้จริง** (Achievable)
- **เกี่ยวข้องกับธุรกิจ** (Relevant)

NFRs ที่กำหนดไว้อย่างชัดเจนจะช่วยให้ทีมพัฒนาสร้างระบบที่มีคุณภาพ เสถียร และตอบโจทย์ความต้องการของผู้ใช้งานได้อย่างแท้จริง

***

# Non-Functional Requirements (NFRs)

Non-Functional Requirements คือข้อกำหนดที่กำหนดคุณภาพและข้อจำกัดของระบบ ไม่ใช่การทำงานเฉพาะอย่าง (What the system does) แต่เป็นการกำหนดว่าระบบควรทำงานอย่างไร (How well the system performs)

## หมวดหมู่หลัก

### 1. **Performance Requirements (ประสิทธิภาพ)**

#### Response Time (เวลาตอบสนong)
- **Web Application**: หน้าเว็บต้องโหลดใน < 2 วินาที
- **API**: REST API ต้องตอบสนองใน < 500ms สำหรับ 95% ของ requests
- **Database Query**: การ query ข้อมูลต้องใช้เวลา < 100ms

#### Throughput (ปริมาณงาน)
- **ระบบ E-commerce**: รองรับการสั่งซื้อ 10,000 transactions/วินาที
- **ระบบ Banking**: ประมวลผล 1 ล้าน transactions/วัน
- **Streaming Service**: รองรับ 100,000 concurrent users

#### Resource Utilization
- **CPU Usage**: ไม่เกิน 80% ในการใช้งานปกติ
- **Memory Usage**: ใช้ RAM ไม่เกิน 4GB per instance
- **Disk I/O**: ไม่เกิน 1000 IOPS

### 2. **Scalability Requirements (ความสามารถในการขยาย)**

#### Horizontal Scaling
- รองรับการเพิ่ม server instances ได้โดยไม่หยุดบริการ
- Auto-scaling based on load (CPU > 70%, Memory > 80%)
- Load balancer รองรับการกระจายโลด

#### Vertical Scaling
- รองรับการเพิ่ม CPU/RAM โดยไม่ต้อง restart
- Database scaling จาก 100GB เป็น 10TB
- Support up to 32 cores และ 256GB RAM

#### Data Scaling
- รองรับข้อมูลได้ถึง 100TB
- Database partitioning/sharding
- Data archiving strategy หลัง 5 ปี

### 3. **Reliability Requirements (ความเชื่อถือได้)**

#### Availability (ความพร้อมใช้งาน)
- **99.9% uptime** = downtime 8.77 ชั่วโมง/ปี
- **99.99% uptime** = downtime 52.6 นาที/ปี
- **99.999% uptime** = downtime 5.26 นาที/ปี

#### Mean Time Between Failures (MTBF)
- MTBF ไม่น้อยกว่า 1,000 ชั่วโมง
- Hardware failure rate < 0.1%

#### Recovery Time
- **RTO (Recovery Time Objective)**: กู้คืนภายใน 4 ชั่วโมง
- **RPO (Recovery Point Objective)**: สูญเสียข้อมูลไม่เกิน 15 นาที
- **MTTR (Mean Time to Repair)**: แก้ไขปัญหาเฉลี่ย 2 ชั่วโมง

### 4. **Security Requirements (ความปลอดภัย)**

#### Authentication & Authorization
- Multi-factor Authentication (MFA)
- Role-based Access Control (RBAC)
- Session timeout หลัง 30 นาทีไม่มีการใช้งาน
- Password complexity: อย่างน้อย 8 ตัวอักษร, มี uppercase, lowercase, number, special character

#### Data Protection
- **Encryption at Rest**: AES-256 สำหรับข้อมูลในฐานข้อมูล
- **Encryption in Transit**: TLS 1.3 สำหรับการสื่อสาร
- **PII Data**: เข้ารหัสข้อมูลส่วนบุคคล

#### Security Compliance
- **GDPR Compliance** สำหรับข้อมูลชาว EU
- **SOC 2 Type II** certification
- **ISO 27001** compliance
- **PCI DSS** สำหรับการประมวลผลบัตรเครดิต

### 5. **Usability Requirements (ความใช้งานได้)**

#### User Experience
- **Learning Curve**: ผู้ใช้ใหม่สามารถใช้งานพื้นฐานได้ใน 15 นาที
- **Task Completion**: ผู้ใช้สามารถทำงานหลักเสร็จใน 3 คลิก
- **Error Recovery**: มี clear error messages และ help text

#### Accessibility
- **WCAG 2.1 AA** compliance
- รองรับ Screen readers
- Keyboard navigation
- Color contrast ratio อย่างน้อย 4.5:1

#### Multi-platform Support
- รองรับ browsers: Chrome, Firefox, Safari, Edge
- Responsive design สำหรับ mobile, tablet, desktop
- Native apps สำหรับ iOS และ Android

### 6. **Maintainability Requirements (ความสามารถในการบำรุงรักษา)**

#### Code Quality
- **Code Coverage**: อย่างน้อย 80%
- **Cyclomatic Complexity**: ไม่เกิน 10
- **Documentation**: API documentation ต้องครบ 100%

#### Deployment & Updates
- **Zero-downtime deployment**
- **Blue-green deployment** capability
- **Rollback** ได้ใน 5 นาที
- **Automated testing** ก่อน deploy

#### Monitoring & Logging
- **Application Performance Monitoring (APM)**
- **Structured logging** ทุก transactions
- **Real-time alerts** สำหรับ critical errors
- **Log retention** 3 เดือน

### 7. **Compatibility Requirements (ความเข้ากันได้)**

#### Browser Compatibility
- Chrome 90+, Firefox 88+, Safari 14+, Edge 90+
- Internet Explorer 11 support (หากจำเป็น)

#### Operating System
- Windows 10/11, macOS 11+, Ubuntu 20.04+
- iOS 14+, Android 9+

#### Integration Compatibility
- RESTful APIs with OpenAPI 3.0 spec
- SOAP services support
- Database: PostgreSQL 13+, MySQL 8+, Oracle 19c+
- Message Queue: RabbitMQ, Apache Kafka

### 8. **Capacity Requirements (ความจุ)**

#### User Capacity
- รองรับ 100,000 concurrent users
- 1 ล้าน registered users
- Peak load: 50,000 requests/second

#### Data Capacity
- Database: 10TB initial, growth 2TB/ปี
- File storage: 100TB
- Backup storage: 500TB
- Log storage: 1TB/เดือน

#### Network Capacity
- Bandwidth: 10 Gbps
- CDN: Global coverage with < 100ms latency
- API rate limiting: 1000 requests/minute per user

### 9. **Compliance Requirements (ข้อกำหนดตามกฎหมาย)**

#### Data Privacy
- **PDPA (Personal Data Protection Act)** ประเทศไทย
- **GDPR** สำหรับลูกค้าใน EU
- **CCPA** สำหรับลูกค้าใน California

#### Industry Standards
- **HIPAA** สำหรับข้อมูลสุขภาพ
- **PCI DSS** สำหรับการชำระเงิน
- **SOX** สำหรับบริษัทจดทะเบียน

#### Audit Requirements
- **Audit trails** สำหรับการเปลี่ยนแปลงข้อมูลสำคัญ
- **Compliance reporting** รายเดือน/รายไตรมาส
- **Data retention policies** ตามกฎหมาย

### 10. **Environmental Requirements (สภาพแวดล้อม)**

#### Infrastructure
- **Data Center**: Tier 3 certified
- **Power**: UPS backup 2 ชั่วโมง
- **Temperature**: 18-24°C
- **Humidity**: 40-60%

#### Disaster Recovery
- **Geographic redundancy**: ต่างจังหวัด
- **Backup sites**: Hot standby
- **Data replication**: Real-time sync

## การกำหนด NFRs ที่ดี

### 1. **SMART Criteria**
- **Specific**: ระบุเฉพาะเจาะจง
- **Measurable**: วัดได้
- **Achievable**: ทำได้จริง
- **Relevant**: เกี่ยวข้องกับธุรกิจ
- **Time-bound**: มีเวลาที่กำหนด

### 2. **ตัวอย่าง NFRs ที่ดี**
```
❌ ไม่ดี: "ระบบต้องเร็ว"
✅ ดี: "หน้าเว็บต้องโหลดภายใน 2 วินาที สำหรับ 95% ของ requests ภายใต้ load 1000 concurrent users"

❌ ไม่ดี: "ระบบต้องปลอดภัย"  
✅ ดี: "ข้อมูลส่วนบุคคลต้องเข้ารหัสด้วย AES-256 และมี role-based access control พร้อม audit log"
```

### 3. **การจัดลำดับความสำคัญ**
- **Critical**: ไม่สามารถปล่อย production ได้หากไม่มี
- **High**: สำคัญมาก ต้องมีใน release แรก
- **Medium**: สำคัญ สามารถเลื่อนไป release ถัดไปได้
- **Low**: Nice to have

### 4. **การทดสอบ NFRs**

#### Performance Testing
- **Load Testing**: ทดสอบ normal load
- **Stress Testing**: ทดสอบ maximum load
- **Volume Testing**: ทดสอบข้อมูลจำนวนมาก
- **Spike Testing**: ทดสอบ sudden load increase

#### Security Testing
- **Penetration Testing**
- **Vulnerability Assessment**
- **Code Security Review**
- **Compliance Audit**

## เครื่องมือสำหรับ NFRs

### Monitoring Tools
- **APM**: New Relic, Dynatrace, AppDynamics
- **Infrastructure**: Prometheus, Grafana, DataDog
- **Logging**: ELK Stack, Splunk

### Testing Tools
- **Performance**: JMeter, LoadRunner, Artillery
- **Security**: OWASP ZAP, Burp Suite, SonarQube
- **Compliance**: Various audit tools

NFRs เป็นปัจจัยสำคัญที่กำหนดคุณภาพและความสำเร็จของระบบ การกำหนด NFRs ที่ชัดเจนและวัดได้จะช่วยให้ทีมพัฒนาสร้างระบบที่ตรงตามความต้องการและความคาดหวังของผู้ใช้และธุรกิจ