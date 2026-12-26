'''RingBuffer Class'''
''' Buffer overrites the last item with the new data, never stops.'''
class RingBuffer:
    '''Initialize the queue'''
    def __init__(self, size):
        self.maxSize = size
        self.queueArray = [0] * size
        self.front = -1
        self.rear = -1

    '''Clear the queue.'''
    def clearQueue(self):
        self.queueArray = [0] * self.maxSize
        
       
    def printQueue(self):
        '''Print the queue - for testing.''' 
        print(self.queueArray)
        #for item in self.queueArray:
        #    print(f"{item}")
    
    
    def returnQueue(self):
        '''Return the entire queue.'''
        return self.queueArray        
     
            
    def enqueue(self, item):
        '''Add an item to the queue.'''
        '''Doesn't add an element, just overrites the item at the current element.'''
        if self.isEmpty():
            self.front = 0
            self.rear = 0
            self.queueArray[self.rear] = item
        else:
            self.rear = (self.rear + 1) % self.maxSize
            #print(f"SelfRear = {self.rear}")
            self.queueArray[self.rear] = item
            '''
            if self.rear == self.front:
                print("Queue is full. Cannot enqueue.")
                self.rear = (self.rear - 1 + self.maxSize) % self.maxSize
            else:
                self.queueArray[self.rear] = item
            '''
    
            
    def dequeue(self):
        '''Remove an item from the queue.'''
        item = -1  # Assuming -1 represents an empty value

        if not self.isEmpty():
            item = self.queueArray[self.front]
            if self.front == self.rear:
                self.front = -1
                self.rear = -1
            else:
                self.front = (self.front + 1) % self.maxSize
        else:
            print("Queue is empty. Cannot dequeue.")

        return item


    def peek(self):
        '''Return the front of the queue.'''
        if not self.isEmpty():
            return self.queueArray[self.front]
        else:
            print("Queue is empty. No peek value.")
            return -1  # Assuming -1 represents an empty value


    def isEmpty(self):
        '''True if empty, False if not.'''
        return self.front == -1 and self.rear == -1


    def clearElement(self, index):
        '''Clear an element at a given index.'''
        #print(f"Clearing element {index}")
        self.queueArray[index] = 0
        
    
    def hasItem(self, item):
        '''Determine if an item is in the queue.'''
        #return True if item in self.queueArray else False
        #print(f"Looking for {item}")
        #self.printQueue()
        try:
            idx = self.queueArray.index(item)
            print(f"Found at index {idx}")
            self.clearElement(idx)
            return True
        except ValueError:
            #print("Not found")
            return False
        
   
    
if __name__ == "__main__":
    ringBuffer = RingBuffer(5)

    ringBuffer.enqueue(1)
    ringBuffer.printQueue()
    ringBuffer.enqueue(2)
    ringBuffer.printQueue()
    ringBuffer.enqueue(3)
    ringBuffer.printQueue()
    
    # Should print 1
    print("Peek:", ringBuffer.peek())

    # Should print 1
    print("Dequeue:", ringBuffer.dequeue())

    # Should print 2
    print("Peek after dequeue:", ringBuffer.peek())
    
    
    
    ringBuffer.printQueue()
    
    print("Clearing queue.")
    ringBuffer.clearQueue()
    
    myq = ringBuffer.returnQueue()
    print(myq)
    
    for i in range(15):
        ringBuffer.enqueue(i)
        ringBuffer.printQueue()
    
    #should be true    
    print(f"{ringBuffer.hasItem(12)}")
    
    ringBuffer.printQueue()
    
    #should be false
    print(f"{ringBuffer.hasItem(77)}")
    
    ringBuffer.enqueue('MIKE')
    ringBuffer.printQueue()
    print(f"{ringBuffer.hasItem('MIKE')}")
    ringBuffer.printQueue()
