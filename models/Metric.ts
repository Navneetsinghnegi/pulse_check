import mongoose , {Schema ,  type Document} from 'mongoose';

export interface IMetric extends Document{
    cpu:number;
    freeMem:number;
    totalMem:number;
    timeStamp:Date;
}

const MetricSchema : Schema = new Schema({
    cpu:{type :Number , required:true},
    freeMem:{type:Number, required:true },
    totalMem:{type:Number , required:true},
    timeStamp:{type:Date , default:Date.now}
})

export default mongoose.model<IMetric>('Metric', MetricSchema);